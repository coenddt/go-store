// mem_other.go —— 非 Windows 平台的 FFI 非托管堆通道桩。
// 纯 Go（无 cgo）约束下标准库没有 malloc 等价物，FFI 出入参缓冲无法在非 Go 堆上分配；
// 明确报错优于静默失守（跨平台编译以 GOOS=linux/darwin 可构建为目标，运行期 FFI 仍以 Windows 为准）。

//go:build !windows

package gostore

import (
	"errors"
	"unsafe"
)

// allocCBytes 非 Windows 桩：编译通过，运行期明确报错（不 panic、不静默）。
func allocCBytes(s string) (unsafe.Pointer, error) {
	return nil, errors.New("FFI 非托管堆通道仅在 Windows 实现（纯 Go 无 malloc；非 Windows 部署需 cgo 分配方案）")
}

func globalFree(p uintptr) {}
