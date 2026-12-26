package protocol

import (
	"crypto/rand"
	"encoding/hex"
)

func NewID() string {
	var b [12]byte
	rand.Read(b[:])
	return hex.EncodeToString(b[:])
}
