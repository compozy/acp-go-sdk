//go:build goexperiment.jsonv2

package acp

// The v2 decoder preserves the error from ToolCallUpdate.UnmarshalJSON.
const nestedDuplicateField = "ToolCallUpdate.toolCallId"
