//go:build !goexperiment.jsonv2

package acp

// encoding/json adds the outer struct and field path to the nested error.
const nestedDuplicateField = "RequestPermissionRequest.toolCall.toolCallId"
