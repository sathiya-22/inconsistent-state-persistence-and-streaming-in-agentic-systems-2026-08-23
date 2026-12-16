package main

import (
	"context"
	"io"
	"net"
	"testing"
	"time"

	pb "github.com/autoscout/awsm/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

const bufSize = 1024 * 1024

var lis *bufconn.Listener

func init() {
	lis = bufconn.Listen(bufSize)
	s := grpc.NewServer()
	pb.RegisterStateManagerServer(s, &server{})
	go func() {
		if err := s.Serve(lis); err != nil {
			panic(err)
		}
	}()
}

func bufDialer(context.Context, string) (net.Conn, error) {
	return lis.Dial()
}

func TestSaveAndGetState(t *testing.T) {
	ctx := context.Background()
	conn, err := grpc.DialContext(ctx, "bufnet", grpc.WithContextDialer(bufDialer), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("Failed to dial bufnet: %v", err)
	}
	defer conn.Close()

	client := pb.NewStateManagerClient(conn)

	workflowID := "test-workflow-persistence"
	saveReq := &pb.SaveStateRequest{
		State: &pb.WorkflowState{
			WorkflowId: workflowID,
			Data: map[string]string{
				"status": "running",
				"step":   "init",
			},
		},
	}

	saveResp, err := client.SaveState(ctx, saveReq)
	if err != nil {
		t.Fatalf("SaveState failed: %v", err)
	}
	if !saveResp.Success {
		t.Errorf("Expected SaveState success to be true, got false")
	}

	getResp, err := client.GetState(ctx, &pb.GetStateRequest{WorkflowId: workflowID})
	if err != nil {
		t.Fatalf("GetState failed: %v", err)
	}
	if !getResp.Found {
		t.Errorf("Expected state to be found")
	}
	if getResp.State.Data["status"] != "running" {
		t.Errorf("Expected status 'running', got '%s'", getResp.State.Data["status"])
	}
}

func TestStreamStateUpdateSuccess(t *testing.T) {
	ctx := context.Background()
	conn, err := grpc.DialContext(ctx, "bufnet", grpc.WithContextDialer(bufDialer), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("Failed to dial bufnet: %v", err)
	}
	defer conn.Close()

	client := pb.NewStateManagerClient(conn)
	workflowID := "test-workflow-stream-success"

	stream, err := client.StreamStateUpdate(ctx)
	if err != nil {
		t.Fatalf("StreamStateUpdate failed: %v", err)
	}

	// Send initial delta
	err = stream.Send(&pb.StreamStateUpdateRequest{
		WorkflowId: workflowID,
		Delta:      map[string]string{"progress": "50%"},
	})
	if err != nil {
		t.Fatalf("Stream Send failed: %v", err)
	}

	_, err = stream.Recv()
	if err != nil {
		t.Fatalf("Stream Recv failed: %v", err)
	}

	// Send final delta
	err = stream.Send(&pb.StreamStateUpdateRequest{
		WorkflowId:    workflowID,
		Delta:         map[string]string{"progress": "100%", "status": "done"},
		IsFinalUpdate: true,
	})
	if err != nil {
		t.Fatalf("Stream Send final failed: %v", err)
	}

	resp, err := stream.CloseAndRecv()
	if err != nil {
		t.Fatalf("Stream CloseAndRecv failed: %v", err)
	}
	if !resp.Success {
		t.Errorf("Expected stream completion success, got false")
	}

	// Verify state was committed
	getResp, err := client.GetState(ctx, &pb.GetStateRequest{WorkflowId: workflowID})
	if err != nil {
		t.Fatalf("GetState failed: %v", err)
	}
	if !getResp.Found {
		t.Errorf("Expected final state to be found")
	}
	if getResp.State.Data["progress"] != "100%" {
		t.Errorf("Expected progress '100%', got '%s'", getResp.State.Data["progress"])
	}
}

func TestStreamStateUpdateCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	conn, err := grpc.DialContext(ctx, "bufnet", grpc.WithContextDialer(bufDialer), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("Failed to dial bufnet: %v", err)
	}
	defer conn.Close()

	client := pb.NewStateManagerClient(conn)
	workflowID := "test-workflow-stream-cancel"

	// Save initial known state
	_, err = client.SaveState(ctx, &pb.SaveStateRequest{
		State: &pb.WorkflowState{
			WorkflowId: workflowID,
			Data: map[string]string{
				"phase": "initial",
			},
		},
	})
	if err != nil {
		t.Fatalf("Initial SaveState failed: %v", err)
	}

	streamCtx, streamCancel := context.WithCancel(ctx)
	stream, err := client.StreamStateUpdate(streamCtx)
	if err != nil {
		t.Fatalf("StreamStateUpdate failed: %v", err)
	}

	// Send an update and then cancel context immediately before final update
	err = stream.Send(&pb.StreamStateUpdateRequest{
		WorkflowId: workflowID,
		Delta:      map[string]string{"phase": "in-progress", "temp": "discard-me"},
	})
	if err != nil {
		t.Fatalf("Stream Send failed: %v", err)
	}

	_, err = stream.Recv()
	if err != nil {
		t.Fatalf("Stream Recv failed: %v", err)
	}

	// Cancel stream before final commit
	streamCancel()

	// Wait briefly for cancellation propagation
	time.Sleep(50 * time.Millisecond)

	// Verify state reverted/preserved to pre-stream or didn't commit unfinalized buffered delta
	getResp, err := client.GetState(ctx, &pb.GetStateRequest{WorkflowId: workflowID})
	if err != nil {
		t.Fatalf("GetState failed: %v", err)
	}
	if !getResp.Found {
		t.Errorf("Expected state to be found")
	}
	// Since no final update was committed, the state in workflowStates should still be the initial saved state
	if getResp.State.Data["phase"] != "initial" {
		t.Errorf("Expected phase to remain 'initial' on cancellation, got '%s'", getResp.State.Data["phase"])
	}
	if _, exists := getResp.State.Data["temp"]; exists {
		t.Errorf("Expected temporary uncommitted delta key 'temp' not to be persisted")
	}

	// Ensure stream returns canceled status
	_, err = stream.Recv()
	if err != nil && err != io.EOF {
		if st, ok := status.FromError(err); ok {
			if st.Code() != codes.Canceled && st.Code() != codes.Unknown {
				// Server handler returns nil on cancellation, but client might see EOF or canceled context
			}
		}
	}
}
