package resource

import (
	"bytes"
	"context"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	gostore "github.com/coenddt/go-store"
	resourcebootstrap "github.com/coenddt/store-resource-bootstrap-go"
)

func TestS3MinIOServiceRoundTripIntegration(t *testing.T) {
	endpoint := os.Getenv("RESOURCE_TEST_S3_ENDPOINT")
	if endpoint == "" {
		t.Skip("设置 RESOURCE_TEST_S3_ENDPOINT 后运行真实 S3/MinIO 验收")
	}
	bucket := os.Getenv("RESOURCE_TEST_S3_BUCKET")
	if bucket == "" {
		bucket = "cs-resource-validation"
	}
	accessKey := os.Getenv("RESOURCE_TEST_S3_ACCESS_KEY")
	secretKey := os.Getenv("RESOURCE_TEST_S3_SECRET_KEY")
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	cfg, err := awsconfig.LoadDefaultConfig(ctx,
		awsconfig.WithRegion("us-east-1"),
		awsconfig.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(accessKey, secretKey, "")),
	)
	if err != nil {
		t.Fatal(err)
	}
	admin := s3.NewFromConfig(cfg, func(o *s3.Options) {
		o.BaseEndpoint = aws.String(endpoint)
		o.UsePathStyle = true
	})
	if _, err := admin.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: aws.String(bucket)}); err != nil {
		u, parseErr := url.Parse(endpoint)
		loopback := parseErr == nil && (u.Hostname() == "127.0.0.1" || u.Hostname() == "localhost" || u.Hostname() == "::1")
		if !loopback {
			t.Fatalf("bucket %q 必须预先存在；仅允许在本机回环 endpoint 自动创建: %v", bucket, err)
		}
		if _, err := admin.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(bucket)}); err != nil {
			t.Fatalf("create validation bucket: %v", err)
		}
	}

	store, err := gostore.Open("sqlite::memory:")
	if err != nil {
		t.Fatalf("open metadata store: %v", err)
	}
	defer store.Close()
	for _, defn := range resourcebootstrap.Schemas() {
		if err := store.Register(defn); err != nil {
			t.Fatal(err)
		}
		if err := store.EnsureTables(defn); err != nil {
			t.Fatal(err)
		}
	}
	options := map[string]any{
		"bucket": bucket, "prefix": "go-validation", "endpoint": endpoint,
		"region": "us-east-1", "forcePathStyle": true,
		"credentials": map[string]any{"accessKeyId": accessKey, "secretAccessKey": secretKey},
	}
	svc, err := New(store, Config{Providers: []ProviderSpec{{Kind: "s3", Options: options}}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte{0, 1, 2, 255, 'm', 'i', 'n', 'i', 'o'}
	put, err := svc.Put(ctx, PutInput{Bytes: payload, FileName: "binary.bin", MIME: "application/octet-stream"})
	if err != nil {
		t.Fatal(err)
	}
	if len(put.Locations) != 1 || put.Locations[0].Status != "ok" {
		t.Fatalf("locations=%+v", put.Locations)
	}
	opened, err := svc.Open(ctx, put.ResourceID, OpenOptions{})
	if err != nil || !bytes.Equal(opened.Bytes, payload) {
		t.Fatalf("open bytes equal=%v err=%v", bytes.Equal(opened.Bytes, payload), err)
	}
	removed, err := svc.Remove(ctx, put.ResourceID, RemoveOptions{})
	if err != nil || len(removed.Removed) != 1 {
		t.Fatalf("remove=%+v err=%v", removed, err)
	}
	provider, err := NewS3Provider(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := provider.Get(ctx, put.Locations[0].Key); err == nil {
		t.Fatal("object still readable after service remove")
	}
	t.Logf("REAL_S3_MINIO_OK bucket=%s resource=%s", bucket, put.ResourceID)
}
