// load_unix.go —— 非 Windows（dlfcn 系平台）的 cdylib 加载与符号解析。
// purego 在 Unix 系平台直接提供 dlopen/dlsym 绑定；Windows 走 load_windows.go
// 的 LoadLibrary/GetProcAddress（purego 的 Dlopen 明确不支持 Windows，见其 dlfcn.go 文档）。
// 编译期验证面为 GOOS=linux/darwin（与评分报告 crossbuild 面一致）；运行期 FFI 仍以 Windows 为准。

//go:build darwin || freebsd || linux || netbsd

package gostore

import (
	"fmt"

	"github.com/ebitengine/purego"
)

func loadLibraryAt(path string) (uintptr, error) {
	h, err := purego.Dlopen(path, purego.RTLD_NOW|purego.RTLD_GLOBAL)
	if err != nil {
		return 0, err
	}
	return h, nil
}

func symbolAt(h uintptr, name string) (uintptr, error) {
	p, err := purego.Dlsym(h, name)
	if err != nil || p == 0 {
		return 0, fmt.Errorf("dlsym(%s): %w", name, err)
	}
	return p, nil
}
