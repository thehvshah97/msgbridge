package stdin

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"

	"github.com/thehvshah97/msgbridge/core"
)

// Source reads one Message per line from standard input.
type Source struct {
	scanner *bufio.Scanner
	seq     int64
}

// NewSource creates a stdin Source. It accepts empty JSON config.
func NewSource(_ json.RawMessage) (core.Source, error) {
	scanner := bufio.NewScanner(os.Stdin)
	// Raise default 64KB token limit to 1MB for larger test payloads.
	scanner.Buffer(make([]byte, 64*1024), 1024*1024)
	return &Source{scanner: scanner}, nil
}

func (s *Source) Read(ctx context.Context) (core.Message, error) {
	if err := ctx.Err(); err != nil {
		return core.Message{}, err
	}
	if !s.scanner.Scan() {
		if err := s.scanner.Err(); err != nil {
			return core.Message{}, err
		}
		return core.Message{}, io.EOF
	}

	s.seq++
	// Copy bytes because bufio.Scanner reuses its internal buffer on the next Scan.
	payload := append([]byte(nil), s.scanner.Bytes()...)
	msg := core.NewMessage("stdin", payload, nil)
	msg.ID = fmt.Sprintf("stdin-%d", s.seq)
	return msg, nil
}

func (s *Source) Close() error {
	return nil
}
