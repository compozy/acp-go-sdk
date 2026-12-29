package acp

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"testing"
	"testing/iotest"
	"time"
)

// Frame parsing must preserve the next message and the final unterminated
// message. Short frames borrow the fixed reader buffer after a large frame.
func TestConnection_ReadMessage(t *testing.T) {
	for _, n := range []int{messageBufferSize - 1, messageBufferSize, 2*messageBufferSize + 9, maxMessageBytes - 1} {
		payload := strings.Repeat("a", n)
		r := bufio.NewReaderSize(strings.NewReader(payload+"\nnext\r\nlast"), messageBufferSize)
		line, err := readMessage(r)
		if err != nil || string(line) != payload {
			t.Fatalf("first frame of %d bytes: got %d bytes, err %v", n, len(line), err)
		}
		line, err = readMessage(r)
		if err != nil || string(line) != "next" || cap(line) > messageBufferSize {
			t.Fatalf("next frame: got %d bytes with capacity %d, err %v", len(line), cap(line), err)
		}
		line, err = readMessage(r)
		if err != io.EOF || string(line) != "last" {
			t.Fatalf("final frame: got %q, err %v", line, err)
		}
	}
}

func TestConnection_RejectsOversizedFrame(t *testing.T) {
	for _, suffix := range []string{"", "\nnext\n"} {
		r := bufio.NewReaderSize(strings.NewReader(strings.Repeat("x", maxMessageBytes)+suffix), messageBufferSize)
		line, err := readMessage(r)
		if line != nil || !errors.Is(err, bufio.ErrTooLong) {
			t.Fatalf("oversized frame: got %d bytes, err %v", len(line), err)
		}
	}
}

func TestConnection_TerminalFrameAtLimit(t *testing.T) {
	payload := strings.Repeat("z", maxMessageBytes)
	// The old scanner also accepted the full limit if EOF arrived with the last bytes.
	source := iotest.DataErrReader(strings.NewReader(payload))
	r := bufio.NewReaderSize(messageSource{source}, messageBufferSize)
	line, err := readMessage(r)
	if err != io.EOF || string(line) != payload {
		t.Fatalf("terminal frame: got %d bytes, err %v", len(line), err)
	}
}

type invalidMessageReader int

func (r invalidMessageReader) Read(p []byte) (int, error) {
	return int(r), nil
}

func TestConnection_ReceiveShutdown(t *testing.T) {
	for _, tc := range []struct {
		name  string
		input io.Reader
		want  error
	}{
		{"transport buffer full", iotest.ErrReader(bufio.ErrBufferFull), bufio.ErrBufferFull},
		{"negative count", invalidMessageReader(-1), bufio.ErrBadReadCount},
		{"impossible count", invalidMessageReader(messageBufferSize + 1), bufio.ErrBadReadCount},
		{"oversized frame", strings.NewReader(strings.Repeat("x", maxMessageBytes) + "\n"), bufio.ErrTooLong},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := NewConnection(func(context.Context, string, json.RawMessage) (any, *RequestError) {
				t.Error("unexpected message")
				return nil, nil
			}, io.Discard, tc.input)
			select {
			case <-c.Done():
				if !errors.Is(c.Cause(), tc.want) {
					t.Fatalf("cause: got %v, want %v", c.Cause(), tc.want)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("connection did not close")
			}
		})
	}
}

func TestConnection_DispatchFinalNotification(t *testing.T) {
	received := make(chan string, 1)
	c := NewConnection(func(_ context.Context, method string, _ json.RawMessage) (any, *RequestError) {
		received <- method
		return nil, nil
	}, io.Discard, strings.NewReader(`{"jsonrpc":"2.0","method":"test/final","params":{}}`))
	select {
	case <-c.Done():
		if err := c.Cause(); err == nil || err.Error() != "peer connection closed" {
			t.Fatalf("unexpected disconnect cause: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("connection did not close")
	}
	select {
	case method := <-received:
		if method != "test/final" {
			t.Fatalf("unexpected method: %q", method)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("missing final notification")
	}
}

type borrowedFrameReader func() ([]byte, error)

func (r borrowedFrameReader) ReadACPFrame() ([]byte, error) { return r() }

func (borrowedFrameReader) Read([]byte) (int, error) {
	return 0, errors.New("unexpected stream read")
}

func TestConnection_FrameReader(t *testing.T) {
	t.Run("line boundaries", func(t *testing.T) {
		atLimit := strings.Repeat("x", maxMessageBytes-1)
		for _, tc := range []struct {
			name     string
			frame    string
			terminal error
			size     int
			want     error
		}{
			{"CRLF", "abc\r\n", nil, 3, nil},
			{"empty line", "\n", nil, 0, nil},
			{"line at limit", atLimit + "\n", nil, maxMessageBytes - 1, nil},
			{"terminal at limit", atLimit + "x", io.EOF, maxMessageBytes, io.EOF},
			{"over limit", atLimit + "x\n", nil, 0, bufio.ErrTooLong},
			{"truncated line", "abc", nil, 0, errInvalidFrame},
			{"two lines", "abc\ndef\n", nil, 0, errInvalidFrame},
			{"no bytes", "", nil, 0, io.ErrNoProgress},
			{"EOF", "", io.EOF, 0, io.EOF},
		} {
			t.Run(tc.name, func(t *testing.T) {
				b := []byte(tc.frame)
				r := newMessageReader(borrowedFrameReader(func() ([]byte, error) { return b, tc.terminal }))
				line, err := r.next()
				if len(line) != tc.size || !errors.Is(err, tc.want) {
					t.Fatalf("got %d bytes, %v", len(line), err)
				}
				if len(line) != 0 && &line[0] != &b[0] {
					t.Fatal("the connection copied the borrowed line")
				}
			})
		}
	})

	t.Run("reader reuses the frame before the handler returns", func(t *testing.T) {
		buffer := make([]byte, 256)
		var index int
		input := borrowedFrameReader(func() ([]byte, error) {
			index++
			if index == 1 {
				n := copy(buffer, "{\"jsonrpc\":\"2.0\",\"method\":\"first\",\"params\":{\"seq\":1}}\n")
				return buffer[:n], nil
			}
			n := copy(buffer, `{"jsonrpc":"2.0","method":"second","params":{"seq":2}}`)
			return buffer[:n], io.EOF
		})
		start := make(chan struct{})
		observed := make(chan string, 2)
		c := NewConnection(func(_ context.Context, method string, params json.RawMessage) (any, *RequestError) {
			<-start
			observed <- method + string(params)
			return nil, nil
		}, io.Discard, input)
		waitDone(t, c.Done())
		close(start)
		for _, want := range []string{`first{"seq":1}`, `second{"seq":2}`} {
			select {
			case got := <-observed:
				if got != want {
					t.Fatalf("received %s, want %s", got, want)
				}
			case <-time.After(time.Second):
				t.Fatalf("missing %s", want)
			}
		}
	})
}

// Compare the same complete line with and without the transport frame boundary.
func BenchmarkConnectionFrameReader(b *testing.B) {
	for _, tc := range []struct {
		name string
		size int
	}{
		{"chunk", 256},
		{"tool", 4 << 20},
	} {
		data := append(bytes.Repeat([]byte{'x'}, tc.size), '\n')
		for _, mode := range []string{"stream", "borrowed"} {
			b.Run(tc.name+"/"+mode, func(b *testing.B) {
				stream := bytes.NewReader(data)
				var source io.Reader = stream
				if mode == "borrowed" {
					source = borrowedFrameReader(func() ([]byte, error) { return data, nil })
				}
				reader := newMessageReader(source)
				b.SetBytes(int64(len(data)))
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					stream.Reset(data)
					line, err := reader.next()
					if err != nil || len(line) != tc.size {
						b.Fatalf("line size = %d, error = %v", len(line), err)
					}
				}
			})
		}
	}
}
