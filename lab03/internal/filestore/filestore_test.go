package filestore

import (
	"errors"
	"testing"
)

func TestValidName(t *testing.T) {
	for name, want := range map[string]bool{
		"hello.txt":   true,
		".hidden":     true,
		"":            false,
		".":           false,
		"..":          false,
		"../x":        false,
		"a/b.txt":     false,
		"/etc/passwd": false,
	} {
		if got := validName(name); got != want {
			t.Errorf("validName(%q) = %v, want %v", name, got, want)
		}
	}
}

func TestStoreGetRemove(t *testing.T) {
	fs := NewFileStore(t.TempDir())
	if err := fs.storeFile("a.txt", []byte("hello")); err != nil {
		t.Fatal(err)
	}
	got, _, err := fs.getFile("a.txt")
	if err != nil || string(got) != "hello" {
		t.Fatalf("getFile = %q, %v", got, err)
	}
	if err := fs.removeFile("a.txt"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := fs.getFile("a.txt"); err == nil {
		t.Fatal("getFile after removeFile: want an error")
	}
	if err := fs.storeFile("../escape.txt", nil); !errors.Is(err, ErrInvalidName) {
		t.Fatalf("storeFile with a path: got %v, want ErrInvalidName", err)
	}
}

