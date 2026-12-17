package crypto

import (
	"bytes"
	"crypto/aes"
	"testing"
)

func TestAesCBCValidation(t *testing.T) {
	key := make([]byte, aes.BlockSize)
	iv := make([]byte, aes.BlockSize)
	plain := []byte("sample segment")
	ciphertext, err := AesEncrypt(plain, key, iv)
	if err != nil {
		t.Fatal(err)
	}
	if data, err := AesDecrypt(ciphertext, key, iv); err != nil || !bytes.Equal(data, plain) {
		t.Fatalf("Decrypt = %q, %v; want %q", data, err, plain)
	}
	if _, err := AesDecrypt(ciphertext[:len(ciphertext)-1], key, iv); err == nil {
		t.Error("Decrypt accepted truncated ciphertext")
	}
	if _, err := AesDecrypt(ciphertext, key, iv[:1]); err == nil {
		t.Error("Decrypt accepted a short IV")
	}
	if _, err := AesEncrypt(plain, key, iv[:1]); err == nil {
		t.Error("Encrypt accepted a short IV")
	}
}
