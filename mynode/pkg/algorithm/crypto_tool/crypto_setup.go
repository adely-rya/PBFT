package crypto_tool

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"fmt"
)

func Generate_Pubkey(numnodes int, numclient int, me string) (Key_list, error) {

	var keys Key_list

	keys.SharedKey = []byte("sharekey")

	keys.Pubkey = make(map[string]ed25519.PublicKey)

	for i := 1; i <= numnodes; i++ {
		node_name := fmt.Sprintf("node%d", i)

		h := sha256.Sum256([]byte(node_name))
		seed := h[:32]

		r := bytes.NewReader(seed)

		pubkey, seckey, err := ed25519.GenerateKey(r)

		if err != nil {
			return keys, fmt.Errorf("generate key filed: %w", err)
		}

		if node_name == me {
			keys.Seckey = seckey
		}

		keys.Pubkey[node_name] = pubkey

	}

	for i := 1; i <= numclient; i++ {
		node_name := fmt.Sprintf("client%d", i)

		h := sha256.Sum256([]byte(node_name))
		seed := h[:32]

		r := bytes.NewReader(seed)

		pubkey, seckey, err := ed25519.GenerateKey(r)

		if err != nil {
			return keys, fmt.Errorf("generate key filed: %w", err)
		}

		if node_name == me {
			keys.Seckey = seckey
		}

		keys.Pubkey[node_name] = pubkey

	}

	return keys, nil

}
