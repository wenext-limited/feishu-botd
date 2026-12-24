package grpcapi

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"io"

	pb "feishu-botd/gen/feishubotd/v1"
	"feishu-botd/internal/notify"
	"feishu-botd/internal/service"
)

const sendFileMaxChunkBytes = 64 * 1024

// SendAgentFile reassembles one file and posts it beside a response. The
// caller is authorized on the header, before any file byte is read.
func (c *commandServer) SendAgentFile(stream pb.CommandService_SendAgentFileServer) error {
	ctx := stream.Context()
	requestID := requestIDFromContext(ctx)

	first, err := stream.Recv()
	if err != nil && !errors.Is(err, io.EOF) {
		return grpcError(notify.BadRequest("stream_failed", "file stream ended early"), requestID)
	}
	header := first.GetHeader()
	if header == nil {
		return grpcError(notify.BadRequest("invalid_frame", "the first frame must be the header"), requestID)
	}
	if err := authorizeAgentFileSend(ctx, header.GetProvider()); err != nil {
		return err
	}
	data, apiErr := receiveAgentFile(stream, header)
	if apiErr != nil {
		return grpcError(apiErr, requestID)
	}

	receipt, apiErr := c.svc.SendAgentFile(ctx, service.SendAgentFileInput{
		Provider:    header.GetProvider(),
		ResponseID:  header.GetResponseId(),
		OperationID: header.GetOperationId(),
		FileName:    header.GetFileName(),
		Data:        data,
	})
	if apiErr != nil {
		return grpcError(apiErr, requestID)
	}
	return stream.SendAndClose(&pb.SendAgentFileResponse{File: agentFollowUpReceiptToProto(receipt)})
}

// receiveAgentFile reads exactly the file the header describes. A stream that
// stops short, runs over, or hashes differently is refused, so a truncated
// file is never sent.
func receiveAgentFile(stream pb.CommandService_SendAgentFileServer, header *pb.SendAgentFileHeader) ([]byte, *notify.APIError) {
	if apiErr := service.ValidateAgentFileName(header.GetFileName()); apiErr != nil {
		return nil, apiErr
	}
	size := header.GetByteSize()
	if size == 0 || size > service.MaxAgentFileBytes {
		return nil, notify.BadRequest("invalid_file", "file must be between 1 byte and 5 MiB")
	}
	if len(header.GetSha256()) != sha256.Size {
		return nil, notify.BadRequest("invalid_file", "sha256 must be the raw 32-byte digest")
	}
	data := make([]byte, 0, size)
	for {
		frame, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, notify.BadRequest("stream_failed", "file stream ended early")
		}
		chunk, ok := frame.GetFrame().(*pb.SendAgentFileRequest_Chunk)
		if !ok {
			return nil, notify.BadRequest("invalid_frame", "every frame after the header must be a chunk")
		}
		part := chunk.Chunk.GetData()
		if len(part) > sendFileMaxChunkBytes {
			return nil, notify.BadRequest("invalid_frame", "a file chunk may not exceed 64 KiB")
		}
		if uint64(len(data)+len(part)) > size {
			return nil, notify.BadRequest("invalid_file", "file is larger than byte_size")
		}
		data = append(data, part...)
	}
	if uint64(len(data)) != size {
		return nil, notify.BadRequest("invalid_file", "file is smaller than byte_size")
	}
	if digest := sha256.Sum256(data); !bytes.Equal(digest[:], header.GetSha256()) {
		return nil, notify.BadRequest("invalid_file", "file does not match sha256")
	}
	return data, nil
}
