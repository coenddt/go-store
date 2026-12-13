package resource

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/s3"
)

type fakeS3Client struct {
	putInput    *s3.PutObjectInput
	getInput    *s3.GetObjectInput
	deleteInput *s3.DeleteObjectInput
	body        []byte
	err         error
}

func (f *fakeS3Client) PutObject(_ context.Context, in *s3.PutObjectInput, _ ...func(*s3.Options)) (*s3.PutObjectOutput, error) {
	f.putInput = in
	if f.err != nil {
		return nil, f.err
	}
	data, err := io.ReadAll(in.Body)
	if err != nil {
		return nil, err
	}
	f.body = data
	return &s3.PutObjectOutput{}, nil
}

func (f *fakeS3Client) GetObject(_ context.Context, in *s3.GetObjectInput, _ ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
	f.getInput = in
	if f.err != nil {
		return nil, f.err
	}
	return &s3.GetObjectOutput{Body: io.NopCloser(bytes.NewReader(f.body))}, nil
}

func (f *fakeS3Client) DeleteObject(_ context.Context, in *s3.DeleteObjectInput, _ ...func(*s3.Options)) (*s3.DeleteObjectOutput, error) {
	f.deleteInput = in
	if f.err != nil {
		return nil, f.err
	}
	return &s3.DeleteObjectOutput{}, nil
}

func TestS3ProviderPrefixMIMEBodyAndDelete(t *testing.T) {
	client := &fakeS3Client{}
	provider := newS3Provider("bucket", "tenant/files///", client)
	ctx := context.Background()
	payload := []byte{0, 1, 2, 255, 'x'}
	if err := provider.Put(ctx, "ab/object", payload, ""); err != nil {
		t.Fatal(err)
	}
	if *client.putInput.Bucket != "bucket" || *client.putInput.Key != "tenant/files/ab/object" {
		t.Fatalf("put bucket/key=%v/%v", *client.putInput.Bucket, *client.putInput.Key)
	}
	if *client.putInput.ContentType != "application/octet-stream" || !bytes.Equal(client.body, payload) {
		t.Fatalf("put mime=%q body=%v", *client.putInput.ContentType, client.body)
	}
	if err := provider.Put(ctx, "image", []byte("x"), "image/png"); err != nil {
		t.Fatal(err)
	}
	if *client.putInput.ContentType != "image/png" {
		t.Fatalf("mime=%q", *client.putInput.ContentType)
	}
	client.body = payload
	got, err := provider.Get(ctx, "ab/object")
	if err != nil || !bytes.Equal(got, payload) || *client.getInput.Key != "tenant/files/ab/object" {
		t.Fatalf("get body=%v err=%v key=%v", got, err, *client.getInput.Key)
	}
	if err := provider.Remove(ctx, "ab/object"); err != nil {
		t.Fatal(err)
	}
	if *client.deleteInput.Key != "tenant/files/ab/object" {
		t.Fatalf("delete key=%v", *client.deleteInput.Key)
	}
}

func TestS3ProviderErrorsAndBucketValidation(t *testing.T) {
	if _, err := NewS3Provider(context.Background(), map[string]any{}); err == nil {
		t.Fatal("missing bucket must fail")
	}
	sentinel := errors.New("s3 unavailable")
	provider := newS3Provider("bucket", "", &fakeS3Client{err: sentinel})
	if err := provider.Put(context.Background(), "k", []byte("v"), ""); !errors.Is(err, sentinel) {
		t.Fatalf("put error=%v", err)
	}
	if _, err := provider.Get(context.Background(), "k"); !errors.Is(err, sentinel) {
		t.Fatalf("get error=%v", err)
	}
	if err := provider.Remove(context.Background(), "k"); !errors.Is(err, sentinel) {
		t.Fatalf("remove error=%v", err)
	}
}

func TestS3PathStyleDefault(t *testing.T) {
	if !s3ForcePathStyle(map[string]any{}, "http://127.0.0.1:9000") {
		t.Fatal("custom endpoint defaults to path style")
	}
	if s3ForcePathStyle(map[string]any{"forcePathStyle": false}, "http://127.0.0.1:9000") {
		t.Fatal("explicit false must win")
	}
	if s3ForcePathStyle(map[string]any{}, "") {
		t.Fatal("AWS default should use virtual-hosted style")
	}
}
