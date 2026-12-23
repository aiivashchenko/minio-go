/*
 * MinIO Go Library for Amazon S3 Compatible Cloud Storage
 * Copyright 2015-2025 MinIO, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package minio

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"testing"

	"github.com/minio/minio-go/v7/pkg/credentials"
)

// Ceph RGW reads rgwx-version-id only from CompleteMultipartUpload, so the
// custom query parameters must reach that request, not only the initiate one.
func TestCustomQueryParamsOnCompleteMultipartUpload(t *testing.T) {
	const param, value = "rgwx-version-id", "v1"
	var (
		mu        sync.Mutex
		completes []url.Values
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		q := r.URL.Query()
		switch {
		case r.Method == http.MethodPost && q.Has("uploads"):
			w.Write([]byte(`<InitiateMultipartUploadResult><Bucket>bucket</Bucket><Key>object</Key><UploadId>id</UploadId></InitiateMultipartUploadResult>`))
		case r.Method == http.MethodPut:
			w.Header().Set("ETag", `"3858f62230ac3c915f300c664312c11f"`)
		case r.Method == http.MethodPost && q.Has("uploadId"):
			mu.Lock()
			completes = append(completes, q)
			mu.Unlock()
			w.Write([]byte(`<CompleteMultipartUploadResult><Bucket>bucket</Bucket><Key>object</Key><ETag>"etag-2"</ETag></CompleteMultipartUploadResult>`))
		default:
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer srv.Close()

	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	limits := UploadLimits{MinPartSize: 1024, MaxSinglePutObjectSize: 4096}
	core, err := NewCore(u.Host, &Options{
		Creds:        credentials.NewStaticV4("ak", "sk", ""),
		Region:       "us-east-1",
		UploadLimits: &limits,
	})
	if err != nil {
		t.Fatal(err)
	}

	opts := PutObjectOptions{PartSize: 1024}
	opts.Internal.CustomQueryParams = url.Values{param: []string{value}}

	data := bytes.Repeat([]byte("a"), 8192)
	for _, withSize := range []int64{int64(len(data)), -1} {
		if _, err := core.Client.PutObject(context.Background(), "bucket", "object",
			bytes.NewReader(data), withSize, opts); err != nil {
			t.Fatalf("PutObject with size %d: %v", withSize, err)
		}
	}
	if _, err := core.CompleteMultipartUpload(context.Background(), "bucket", "object", "id",
		[]CompletePart{{PartNumber: 1, ETag: "etag"}}, opts); err != nil {
		t.Fatalf("Core.CompleteMultipartUpload: %v", err)
	}

	if len(completes) != 3 {
		t.Fatalf("got %d CompleteMultipartUpload requests, want 3", len(completes))
	}
	for i, q := range completes {
		if got := q.Get(param); got != value {
			t.Errorf("complete request %d: %s = %q, want %q", i, param, got, value)
		}
		if got := q.Get("uploadId"); got != "id" {
			t.Errorf("complete request %d: uploadId = %q, want %q", i, got, "id")
		}
	}
}

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestCustomQueryParamsOnMakeBucketAndRemoveObject(t *testing.T) {
	var got *http.Request
	client, err := New("s3.example.com", &Options{
		Creds:        credentials.NewStaticV4("ak", "sk", ""),
		Region:       "us-east-1",
		BucketLookup: BucketLookupDNS,
		Transport: roundTripperFunc(func(r *http.Request) (*http.Response, error) {
			got = r
			status := http.StatusOK
			if r.Method == http.MethodDelete {
				status = http.StatusNoContent
			}
			return &http.Response{StatusCode: status, Header: http.Header{}, Body: http.NoBody, Request: r}, nil
		}),
	})
	if err != nil {
		t.Fatal(err)
	}

	params := url.Values{"rgwx-uid": {"owner"}, "rgwx-version-id": {"v1"}}
	encoded := params.Encode()
	makeBucket := func(params url.Values) error {
		return client.MakeBucket(context.Background(), "bucket", MakeBucketOptions{CustomQueryParams: params})
	}
	removeObject := func(versionID string, params url.Values) error {
		opts := RemoveObjectOptions{VersionID: versionID}
		opts.Internal.CustomQueryParams = params
		return client.RemoveObject(context.Background(), "bucket", "object", opts)
	}
	for _, tc := range []struct {
		name, host, path, query string
		call                    func() error
	}{
		// CreateBucket must stay path style: the bucket host may not resolve yet.
		{"make bucket", "s3.example.com", "/bucket/", encoded, func() error { return makeBucket(params) }},
		{"make bucket without params", "s3.example.com", "/bucket/", "", func() error { return makeBucket(nil) }},
		{"remove object", "bucket.s3.example.com", "/object", encoded, func() error { return removeObject("", params) }},
		{"remove version", "bucket.s3.example.com", "/object", encoded + "&versionId=v0", func() error { return removeObject("v0", params) }},
		{"remove object without params", "bucket.s3.example.com", "/object", "", func() error { return removeObject("", nil) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.call(); err != nil {
				t.Fatal(err)
			}
			if got.URL.Host != tc.host || got.URL.Path != tc.path || got.URL.RawQuery != tc.query {
				t.Errorf("got URL %s, want host %q, path %q, query %q", got.URL, tc.host, tc.path, tc.query)
			}
		})
	}
}
