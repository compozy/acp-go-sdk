package acp

import (
	"context"
	"encoding/json"
)

// RequestResult holds the final response to SendRequestAsync.
type RequestResult[T any] struct {
	Value T
	Err   error
}

// SendRequestAsync writes a request before it returns. The peer can still reject the request.
// The buffered channel receives one result after the same notification barrier as SendRequest.
// Cancel ctx if you no longer need the result. Cancellation releases the pending request even without a reader.
func SendRequestAsync[T any](c *Connection, ctx context.Context, method string, params any) (<-chan RequestResult[T], error) {
	if cause := context.Cause(ctx); cause != nil {
		return nil, toReqErr(cause)
	}
	sent, err := c.sendRequest(method, params, nil)
	if err != nil {
		return nil, err
	}
	sent.async = true
	result := make(chan RequestResult[T], 1)
	go func() {
		defer close(result)
		raw, err := sent.wait(ctx)
		value, err := decodeRequestResult[T](raw, err)
		result <- RequestResult[T]{Value: value, Err: err}
	}()
	return result, nil
}

func decodeRequestResult[T any](raw json.RawMessage, err error) (T, error) {
	var result T
	if err != nil {
		return result, err
	}
	if len(raw) > 0 {
		if err := decodeJSON(raw, &result); err != nil {
			return result, NewInternalError(map[string]any{"error": err.Error()})
		}
	}
	return result, nil
}
