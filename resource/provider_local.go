package resource

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// LocalProvider stores files below an absolute root.
type LocalProvider struct{ root string }

// NewLocalProvider creates a confined filesystem provider. Empty root uses
// ".resource-store", matching Node; relative roots are resolved from cwd.
func NewLocalProvider(root string) (*LocalProvider, error) {
	if strings.TrimSpace(root) == "" {
		root = ".resource-store"
	}
	absolute, err := filepath.Abs(root)
	if err != nil {
		return nil, err
	}
	return &LocalProvider{root: filepath.Clean(absolute)}, nil
}

// NewProviderFromSpec constructs local and S3-compatible providers. OSS and
// custom kinds must be supplied by the host Factory, never replaced by local.
func NewProviderFromSpec(spec ProviderSpec) (Provider, error) {
	switch spec.Kind {
	case "local", "":
		root, _ := spec.Options["baseDir"].(string)
		return NewLocalProvider(root)
	case "s3":
		return NewS3Provider(context.Background(), spec.Options)
	case "oss":
		return nil, fmt.Errorf("provider %q 需要宿主注入 OSS 专用实现（virtual-hosted 与签名配置）", spec.Kind)
	default:
		return nil, fmt.Errorf("未知 resource provider kind %q", spec.Kind)
	}
}

// DefaultFactory is the package provider factory.
var DefaultFactory Factory = NewProviderFromSpec

func (p *LocalProvider) fullPath(key string) (string, error) {
	if key == "" {
		return "", fmt.Errorf("ERR:RESOURCE key 为空")
	}
	path := filepath.Clean(filepath.Join(p.root, key))
	relative, err := filepath.Rel(p.root, path)
	if err != nil || relative == "." || relative == ".." || strings.HasPrefix(relative, ".."+string(filepath.Separator)) || filepath.IsAbs(relative) {
		return "", fmt.Errorf("ERR:RESOURCE key 越界（越出 baseDir）: %s", key)
	}
	return path, nil
}

// Put creates parent directories and writes the bytes atomically enough for a
// single host: a temporary file in the target directory followed by rename.
func (p *LocalProvider) Put(ctx context.Context, key string, data []byte, _ string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	path, err := p.fullPath(key)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".upload-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer func() { _ = os.Remove(tmpName) }()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmpName, path)
}

// Get reads one object.
func (p *LocalProvider) Get(ctx context.Context, key string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	path, err := p.fullPath(key)
	if err != nil {
		return nil, err
	}
	return os.ReadFile(path)
}

// Remove removes one object and ignores only not-exist errors.
func (p *LocalProvider) Remove(ctx context.Context, key string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	path, err := p.fullPath(key)
	if err != nil {
		return err
	}
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}
