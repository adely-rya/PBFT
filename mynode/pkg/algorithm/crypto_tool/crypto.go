package crypto_tool

import (
	"crypto/ed25519"
	"crypto/hmac"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"mynode/pkg/common"

	"github.com/zeebo/blake3"
	"golang.org/x/crypto/blake2b"
)

var hash_type = "blake3" //blake3 blake2b sha1 sha256

type Key_list struct {
	Seckey    ed25519.PrivateKey
	Pubkey    map[string]ed25519.PublicKey
	SharedKey []byte
}

func MakeDigest(msg common.MessageBody) ([]byte, error) {
	var zero []byte

	jsonMsg, err := json.Marshal(msg)
	if err != nil {
		return zero, fmt.Errorf("json serialize error: %w", err)
	}

	switch hash_type {
	case "sha256":
		h := sha256.New()
		h.Write(jsonMsg)
		return h.Sum(nil), nil

	case "sha1":
		h := sha1.New()
		h.Write(jsonMsg)
		return h.Sum(nil), nil

	case "blake2b":
		h, err := blake2b.New256(nil)
		if err != nil {
			return zero, fmt.Errorf("blake2b init error: %w", err)
		}
		h.Write(jsonMsg)
		return h.Sum(nil), nil

	case "blake3":
		sum := blake3.Sum256(jsonMsg)
		return sum[:], nil

	default:
		return zero, fmt.Errorf("unsupported hash type: %s", hash_type)
	}
}

type Sign_mode uint8

const (
	Ed Sign_mode = iota
	Hmac
)

func SignDigest(digest []byte, key_list Key_list, mode Sign_mode) ([]byte, error) {

	switch mode {
	case Ed:
		return ed25519.Sign(key_list.Seckey, digest), nil
	case Hmac:
		mac := hmac.New(sha256.New, key_list.SharedKey) // HMACはSHA-256でもOK
		mac.Write(digest)
		return mac.Sum(nil), nil
	default:
		return nil, fmt.Errorf("Sign type is bad")
	}

}

func Verify_message(sign []byte, digest []byte, from string, key_list Key_list, mode Sign_mode) bool {

	switch mode {
	case Ed:
		return ed25519.Verify(key_list.Pubkey[from], digest, sign)
	case Hmac:
		return ValidMAC(digest, sign, key_list.SharedKey)
	default:
		return false
	}
}

func ValidMAC(message, messageMAC, key []byte) bool {
	mac := hmac.New(sha256.New, key)
	mac.Write(message)
	expectedMAC := mac.Sum(nil)
	return hmac.Equal(messageMAC, expectedMAC)
}
