package llm

import (
	"context"
	"strings"
	"sync"
	"testing"

	"github.com/coenddt/go-store/ask"
)

func TestRegisterGetDuplicateAndMissing(t *testing.T) {
	ResetForTest()
	defer ResetForTest()
	client := func(context.Context, []ask.Message) (string, error) { return "ok", nil }
	if err := Register("main", client); err != nil {
		t.Fatal(err)
	}
	if err := Register("main", client); err == nil || !strings.Contains(err.Error(), "重复注册") {
		t.Fatalf("duplicate err=%v", err)
	}
	got, err := Get("main")
	if err != nil {
		t.Fatal(err)
	}
	raw, err := got(context.Background(), nil)
	if err != nil || raw != "ok" {
		t.Fatalf("raw=%q err=%v", raw, err)
	}
	if _, err := Get("other"); err == nil || !strings.Contains(err.Error(), "main") {
		t.Fatalf("missing err=%v", err)
	}
	if err := Register("", client); err == nil {
		t.Fatal("empty name must fail")
	}
	if err := Register("nil", nil); err == nil {
		t.Fatal("nil client must fail")
	}
}

func TestConcurrentRegisterDistinctNames(t *testing.T) {
	ResetForTest()
	defer ResetForTest()
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_ = Register(string(rune('a'+i)), func(context.Context, []ask.Message) (string, error) { return "", nil })
		}(i)
	}
	wg.Wait()
}
