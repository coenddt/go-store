// mem_windows.go —— Windows 非托管堆工具（GlobalAlloc/GlobalFree，回调返回缓冲区的生命周期锚点）。
// FFI 入参/返回缓冲必须在非 Go 堆上（GC 不移动不回收），Windows 走 kernel32 固定地址分配。

//go:build windows

package gostore

import (
	"fmt"
	"syscall"
	"unsafe"
)

var (
	modkernel32     = syscall.NewLazyDLL("kernel32.dll")
	procGlobalAlloc = modkernel32.NewProc("GlobalAlloc")
	procGlobalFree  = modkernel32.NewProc("GlobalFree")
)

// gmemFixed：固定地址分配（返回值即内存地址，不可被系统移动）。
const gmemFixed = 0x0000

// allocCBytes 分配 NUL 结尾副本到非托管堆。
// GlobalAlloc 返回的句柄是非 Go 堆地址（GC 不移动不回收），
// 一次转换为 unsafe.Pointer 后用 unsafe.Add 填充（vet unsafeptr 对该句柄重建豁免标注）。
func allocCBytes(s string) (unsafe.Pointer, error) {
	b := make([]byte, len(s)+1)
	copy(b, s)
	h, _, callErr := procGlobalAlloc.Call(gmemFixed, uintptr(len(b)))
	if h == 0 {
		return nil, fmt.Errorf("GlobalAlloc 失败: %v", callErr)
	}
	bp := unsafe.Pointer(h) //nolint:govet // GlobalAlloc 非托管句柄（非 Go 堆），FFI 必需重建
	for i := range b {
		*(*byte)(unsafe.Add(bp, i)) = b[i]
	}
	return bp, nil
}

func globalFree(p uintptr) {
	if p != 0 {
		_, _, _ = procGlobalFree.Call(p)
	}
}
