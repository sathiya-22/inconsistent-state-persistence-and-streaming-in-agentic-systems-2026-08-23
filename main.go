package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"sync"
	"time"

	pb "github.com/autoscout/awsm/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	port = ":50051"
)

// In-memory store for workflow states.
// In a real system, this would be a persistent database.
var (
	workflowStates = make(map[string]*pb.WorkflowState)
	stateMu        sync.RWMutex // Protects workflowStates
	streamingMu    sync.Mutex   // Protects concurrent streaming updates for the same workflow
)

type server struct {
	pb.UnimplementedStateManagerServer
}

func (s *server) SaveState(ctx context.Context, req *pb.SaveStateRequest) (*pb.SaveStateResponse, error) {
	stateMu.Lock()
	defer stateMu.Unlock()

	req.State.Timestamp = time.Now().UnixMilli()
	workflowStates[req.State.WorkflowId] = req.State
	log.Printf("Saved state for workflow %s at %d", req.State.WorkflowId, req.State.Timestamp)
	return &pb.SaveStateResponse{Success: true, Message: "State saved successfully"}, nil
}

func (s *server) GetState(ctx context.Context, req *pb.GetStateRequest) (*pb.GetStateResponse, error) {
	stateMu.RLock()
	defer stateMu.RUnlock()

	if state, found := workflowStates[req.WorkflowId]; found {
		log.Printf("Retrieved state for workflow %s (timestamp: %d)", req.WorkflowId, state.Timestamp)
		return &pb.GetStateResponse{State: state, Found: true}, nil
	}
	log.Printf("State for workflow %s not found", req.WorkflowId)
	return &pb.GetStateResponse{Found: false}, nil
}

func (s *server) StreamStateUpdate(stream pb.StateManager_StreamStateUpdateServer) error {
	var (
		workflowID     string
		initialState   *pb.WorkflowState
		bufferedState  *pb.WorkflowState // State built up during streaming
		lastCommitted  *pb.WorkflowState // Last state successfully committed
		streamActive   bool
		streamLock     sync.Mutex
	)

	// Use a dedicated lock for this workflow's streaming to prevent concurrent streams
	// from interfering with each other's buffered state.
	// This is a simplified approach; a real system might use per-workflow mutexes or more complex state management.
	streamingMu.Lock()
	defer streamingMu.Unlock() // Ensure this global lock is released

	for {
		req, err := stream.Recv()
		if err == nil && !streamActive {
			workflowID = req.WorkflowId
			streamActive = true

			// Retrieve the current state to use as a base for updates
			stateMu.RLock()
			baseState, found := workflowStates[workflowID]
			stateMu.RUnlock()

			if !found {
				// If no initial state, create an empty one
				initialState = &pb.WorkflowState{
					WorkflowId: workflowID,
					Data:       make(map[string]string),
					Timestamp:  time.Now().UnixMilli(),
				}
			} else {
				// Deep copy the base state to avoid modifying it directly during streaming
				initialState = &pb.WorkflowState{
					WorkflowId: baseState.WorkflowId,
					Data:       make(map[string]string),
					Timestamp:  baseState.Timestamp,
				}
				for k, v := range baseState.Data {
					initialState.Data[k] = v
				}
			}
			bufferedState = initialState
			lastCommitted = initialState // Initially, the last committed state is the base
			log.Printf("Starting stream for workflow %s. Base timestamp: %d", workflowID, initialState.Timestamp)
		}

		if err != nil {
			if status.Code(err) == codes.Canceled {
				log.Printf("Stream for workflow %s cancelled by client. Preserving last committed state (timestamp: %d).", workflowID, lastCommitted.Timestamp)
				// On cancellation, revert to the last successfully committed state
				// (which is `lastCommitted` if no `is_final_update` was processed,
				// or the base state if nothing was committed).
				// No need to explicitly revert here, as the bufferedState was never committed.
				// The `lastCommitted` already holds the state we want to preserve.
				return nil
			}
			log.Printf("Error receiving stream for workflow %s: %v", workflowID, err)
			return err
		}

		streamLock.Lock() // Protect bufferedState for this specific stream
		// Apply delta to the buffered state
		for k, v := range req.Delta {
			bufferedState.Data[k] = v
		}
		bufferedState.Timestamp = time.Now().UnixMilli() // Update timestamp on each change
		streamLock.Unlock()

		log.Printf("Workflow %s: Applied delta. Buffered state size: %d, is_final: %t",
			workflowID, len(bufferedState.Data), req.IsFinalUpdate)

		// If this is the final update or a significant checkpoint, commit the buffered state
		if req.IsFinalUpdate {
			stateMu.Lock()
			// Deep copy the buffered state to commit it
			committedState := &pb.WorkflowState{
				WorkflowId: bufferedState.WorkflowId,
				Data:       make(map[string]string),
				Timestamp:  bufferedState.Timestamp,
			}
			for k, v := range bufferedState.Data {
				committedState.Data[k] = v
			}
			workflowStates[workflowID] = committedState
			lastCommitted = committedState // Update last committed
			stateMu.Unlock()

			log.Printf("Workflow %s: Final update committed. New state timestamp: %d", workflowID, committedState.Timestamp)

			return stream.SendAndClose(&pb.StreamStateUpdateResponse{
				Success:           true,
				Message:           "Stream completed and state committed.",
				CommittedTimestamp: committedState.Timestamp,
			})
		}

		// For non-final updates, acknowledge receipt
		if err := stream.Send(&pb.StreamStateUpdateResponse{
			Success:           true,
			Message:           "Delta applied to buffered state.",
			CommittedTimestamp: bufferedState.Timestamp, // Acknowledge current buffered state timestamp
		}); err != nil {
			log.Printf("Error sending stream response for workflow %s: %v", workflowID, err)
			return err
		}
	}
}

func main() {
	lis, err := net.Listen("tcp", port)
	if err != nil {
		log.Fatalf("failed to listen: %v", err)
	}
	s := grpc.NewServer()
	pb.RegisterStateManagerServer(s, &server{})
	log.Printf("server listening at %v", lis.Addr())
	if err := s.Serve(lis); err != nil {
		log.Fatalf("failed to serve: %v", err)
	}
}
