package transmission

import "testing"

func TestDissolve(t *testing.T) {
	println(nodenametoaddr("node50"))
	println(addrtonodename("172.20.0.40:8888"))

	println(nodenametoaddr("client1"))
	println(addrtonodename("172.20.0.201:8888"))

}
