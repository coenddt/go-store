package resource

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// S3Client is the subset of the AWS S3 API used by the resource service.
type S3Client interface {
	PutObject(context.Context, *s3.PutObjectInput, ...func(*s3.Options)) (*s3.PutObjectOutput, error)
	GetObject(context.Context, *s3.GetObjectInput, ...func(*s3.Options)) (*s3.GetObjectOutput, error)
	DeleteObject(context.Context, *s3.DeleteObjectInput, ...func(*s3.Options)) (*s3.DeleteObjectOutput, error)
}

// S3Provider stores objects in an S3-compatible bucket.
type S3Provider struct {
	client S3Client
	bucket string
	prefix string
}

// NewS3Provider constructs an S3 provider. Static credentials are optional;
// without them the AWS default credential chain is used.
func NewS3Provider(ctx context.Context, options map[string]any) (*S3Provider, error) {
	bucket, _ := options["bucket"].(string)
	if strings.TrimSpace(bucket) == "" {
		return nil, fmt.Errorf("s3 provider 需要 options.bucket")
	}
	if injected, ok := options["client"].(S3Client); ok {
		return newS3Provider(bucket, stringOption(options, "prefix"), injected), nil
	}
	region := stringOption(options, "region")
	if region == "" {
		region = "us-east-1"
	}
	loadOptions := []func(*awsconfig.LoadOptions) error{awsconfig.WithRegion(region)}
	if creds, ok := options["credentials"].(map[string]any); ok {
		accessKey := stringOption(creds, "accessKeyId")
		secretKey := stringOption(creds, "secretAccessKey")
		if accessKey != "" || secretKey != "" {
			if accessKey == "" || secretKey == "" {
				return nil, fmt.Errorf("s3 credentials 必须同时提供 accessKeyId 与 secretAccessKey")
			}
			loadOptions = append(loadOptions, awsconfig.WithCredentialsProvider(
				credentials.NewStaticCredentialsProvider(accessKey, secretKey, stringOption(creds, "sessionToken")),
			))
		}
	}
	cfg, err := awsconfig.LoadDefaultConfig(ctx, loadOptions...)
	if err != nil {
		return nil, fmt.Errorf("s3 配置加载失败: %w", err)
	}
	endpoint := stringOption(options, "endpoint")
	forcePath := s3ForcePathStyle(options, endpoint)
	client := s3.NewFromConfig(cfg, func(o *s3.Options) {
		if endpoint != "" {
			o.BaseEndpoint = aws.String(endpoint)
		}
		o.UsePathStyle = forcePath
	})
	return newS3Provider(bucket, stringOption(options, "prefix"), client), nil
}

func newS3Provider(bucket, prefix string, client S3Client) *S3Provider {
	return &S3Provider{bucket: bucket, prefix: strings.TrimRight(prefix, "/"), client: client}
}

func stringOption(options map[string]any, key string) string {
	value, _ := options[key].(string)
	return value
}

func s3ForcePathStyle(options map[string]any, endpoint string) bool {
	if value, ok := options["forcePathStyle"].(bool); ok {
		return value
	}
	return endpoint != ""
}

func (p *S3Provider) objectKey(key string) string {
	if p.prefix == "" {
		return key
	}
	return p.prefix + "/" + key
}

// Put uploads one object with its MIME type.
func (p *S3Provider) Put(ctx context.Context, key string, data []byte, mime string) error {
	if mime == "" {
		mime = "application/octet-stream"
	}
	_, err := p.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(p.bucket), Key: aws.String(p.objectKey(key)),
		Body: bytes.NewReader(data), ContentType: aws.String(mime),
	})
	if err != nil {
		return fmt.Errorf("s3 PutObject %s: %w", key, err)
	}
	return nil
}

// Get downloads and closes one object.
func (p *S3Provider) Get(ctx context.Context, key string) ([]byte, error) {
	out, err := p.client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(p.bucket), Key: aws.String(p.objectKey(key)),
	})
	if err != nil {
		return nil, fmt.Errorf("s3 GetObject %s: %w", key, err)
	}
	if out.Body == nil {
		return nil, fmt.Errorf("s3 GetObject %s 返回空 Body", key)
	}
	defer out.Body.Close()
	data, err := io.ReadAll(out.Body)
	if err != nil {
		return nil, fmt.Errorf("s3 读取对象 %s 失败: %w", key, err)
	}
	return data, nil
}

// Remove deletes one object. S3 DeleteObject is idempotent.
func (p *S3Provider) Remove(ctx context.Context, key string) error {
	_, err := p.client.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: aws.String(p.bucket), Key: aws.String(p.objectKey(key)),
	})
	if err != nil {
		return fmt.Errorf("s3 DeleteObject %s: %w", key, err)
	}
	return nil
}
