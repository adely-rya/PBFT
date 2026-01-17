package transmission

import (
	"fmt"
	"net"
	"strconv"
	"strings"
)

func nodenametoaddr(nodename string) (string, error) {
	if len(nodename) < 2 {
		return "", fmt.Errorf("invalid nodename: %q", nodename)
	}

	prefix := nodename[0]

	switch prefix {
	case 'n':
		numStr := nodename[4:]
		nodenumber, err := strconv.Atoi(numStr)

		if err != nil {
			return "", fmt.Errorf("invalid node number: %q", nodename)
		}

		return fmt.Sprintf("172.20.0.%d:8888", nodenumber+1), nil
	case 'c':

		numStr := nodename[6:]
		nodenumber, err := strconv.Atoi(numStr)

		if err != nil {
			return "", fmt.Errorf("invalid node number: %q", nodename)
		}

		return fmt.Sprintf("172.20.0.%d:8888", nodenumber+200), nil
	default:
		return "", fmt.Errorf("unknown nodename prefix: %q", nodename)
	}
}

func addrtonodename(addr string) (string, error) {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return "", fmt.Errorf("invalid addr format %q: %w", addr, err)
	}

	parts := strings.Split(host, ".")

	if len(parts) != 4 {
		return "", fmt.Errorf("invalid IPv4 address: %q", host)
	}

	nodenumber, err := strconv.Atoi(parts[3]) //string to int

	if err != nil {
		return "", fmt.Errorf("invalid node number in addr: %q: %w", addr, err)
	}

	if nodenumber < 201 {
		return fmt.Sprintf("node%d", nodenumber-1), nil
	} else {
		return fmt.Sprintf("client%d", nodenumber-200), nil
	}

}
