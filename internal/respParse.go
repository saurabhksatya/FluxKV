package internal

import (
	"bufio"
	"fmt"
	"io"
	"strconv"
	"strings"
)

// RESP bulk strings are length-prefixed and may contain whitespace or CRLF.
func ReadRespCommand(r *bufio.Reader) ([]string, error) {
	n, err := readLength(r, '*')
	if err != nil {
		return nil, err
	}
	var args []string
	for range n {
		length, err := readLength(r, '$')
		if err != nil {
			return nil, err
		}
		var value strings.Builder
		if _, err = io.CopyN(&value, r, length); err != nil {
			return nil, err
		}
		var end [2]byte
		if _, err = io.ReadFull(r, end[:]); err != nil {
			return nil, err
		}
		if string(end[:]) != "\r\n" {
			return nil, fmt.Errorf("invalid bulk string terminator")
		}
		args = append(args, value.String())
	}
	return args, nil
}

func readLength(r *bufio.Reader, kind byte) (int64, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return 0, err
	}
	if len(line) < 4 || line[0] != kind || !strings.HasSuffix(line, "\r\n") {
		return 0, fmt.Errorf("expected RESP %c length", kind)
	}
	n, err := strconv.ParseInt(line[1:len(line)-2], 10, 64)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("invalid RESP length")
	}
	return n, nil
}
