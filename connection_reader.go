package acp

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
)

const (
	messageBufferSize = 64 << 10
	maxMessageBytes   = 10 << 20
)

// FrameReader supplies complete ACP lines. NewConnection uses ReadACPFrame
// instead of Read when peerOutput implements this interface.
// Each line includes its newline and has at most 10 MiB. The final line can
// omit the newline if ReadACPFrame also returns a terminal error.
// The reader owns the bytes. They must remain valid until the next call.
type FrameReader interface {
	io.Reader
	ReadACPFrame() ([]byte, error)
}

type messageReader struct {
	frames FrameReader
	stream *bufio.Reader
}

func newMessageReader(source io.Reader) messageReader {
	if frames, ok := source.(FrameReader); ok {
		return messageReader{frames: frames}
	}
	return messageReader{stream: bufio.NewReaderSize(messageSource{source}, messageBufferSize)}
}

var errInvalidFrame = errors.New("the ACP reader must return one complete line")

func (r messageReader) next() ([]byte, error) {
	if r.frames == nil {
		return readMessage(r.stream)
	}
	line, err := r.frames.ReadACPFrame()
	if len(line) > maxMessageBytes {
		return nil, bufio.ErrTooLong
	}
	if len(line) == 0 {
		if err == nil {
			return nil, io.ErrNoProgress
		}
		return nil, err
	}
	if line[len(line)-1] == '\n' {
		line = line[:len(line)-1]
	} else if err == nil {
		return nil, errInvalidFrame
	}
	if bytes.IndexByte(line, '\n') >= 0 {
		return nil, errInvalidFrame
	}
	return bytes.TrimSuffix(line, []byte("\r")), err
}

// messageSource distinguishes a terminal transport error from ReadSlice's
// internal fragment signal, even if the transport also uses bufio.
type messageSource struct{ io.Reader }

func (s messageSource) Read(p []byte) (int, error) {
	n, err := s.Reader.Read(p)
	if n < 0 || n > len(p) {
		return 0, bufio.ErrBadReadCount
	}
	if err == bufio.ErrBufferFull {
		return n, fmt.Errorf("read ACP message: %w", err)
	}
	return n, err
}

// readMessage borrows the reader buffer for short lines. The caller must
// consume the result before the next read. Only a fragmented line needs
// extra storage, which the connection can release as soon as it parses it.
func readMessage(reader *bufio.Reader) ([]byte, error) {
	var joined []byte
	for {
		part, err := reader.ReadSlice('\n')
		size := len(joined) + len(part)
		// Like ScanLines, include the delimiter in the maximum token size.
		if size > maxMessageBytes || (size == maxMessageBytes && err == bufio.ErrBufferFull) {
			return nil, bufio.ErrTooLong
		}
		if len(joined) != 0 || err == bufio.ErrBufferFull {
			if cap(joined) < size {
				// Reserve another fragment on the first split. Double subsequent allocations.
				next := max(size, 2*messageBufferSize, 2*cap(joined))
				grown := make([]byte, len(joined), min(maxMessageBytes, next))
				copy(grown, joined)
				joined = grown
			}
			joined = append(joined, part...)
			if err == bufio.ErrBufferFull {
				continue
			}
			part = joined
		}
		return bytes.TrimSuffix(bytes.TrimSuffix(part, []byte("\n")), []byte("\r")), err
	}
}
