package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"time"

	pb "github.com/autoscout/awsm/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const (
	address = "localhost:50051"
)

func main() {
	conn, err := grpc.Dial(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("did not connect: %v", err)
	}
	defer conn.Close()
	c := pb.NewStateManagerClient(conn)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	workflowID := "test-agent-workflow-123"

	// 1. Initial State Save
	fmt.Println("\n--- 1. Saving initial state ---")
	initialData := map[string]string{
		"agent_status": "initialized",
		"task_id":      "T1001",
		"user_id":      "U007",
	}
	initialState := &pb.WorkflowState{
		WorkflowId: workflowID,
		Data:       initialData,
	}
	saveRes, err := c.SaveState(ctx, &pb.SaveStateRequest{State: initialState})
	if err != nil {
		log.Fatalf("could not save initial state: %v", err)
	}
	fmt.Printf("Initial state saved: %v\n", saveRes.Message)

	// 2. Stream State Updates (and simulate cancellation)
	fmt.Println("\n--- 2. Streaming state updates with cancellation simulation ---")
	streamCtx, streamCancel := context.WithCancel(context.Background())
	stream, err := c.StreamStateUpdate(streamCtx)
	if err != nil {
		log.Fatalf("could not open stream: %v", err)
	}

	updates := []map[string]string{
		{"step": "1", "progress": "25%", "log": "fetching data"},
		{"step": "2", "progress": "50%", "data_count": "100"},
		{"step": "3", "progress": "75%", "status": "processing"},
		// This update will not be fully committed due to cancellation
		{"step": "4", "progress": "90%", "intermediate_result": "partial_res"},
	}

	for i, update := range updates {
		req := &pb.StreamStateUpdateRequest{
			WorkflowId: workflowID,
			Delta:      update,
		}
		if i == len(updates)-1 {
			// Don't set is_final_update for the last one to simulate cancellation before final commit
			// req.IsFinalUpdate = true
			fmt.Println("Sending final delta, but client will cancel before marking as final.")
		}

		err := stream.Send(req)
		if err != nil {
			log.Printf("Error sending stream update %d: %v", i, err)
			break
		}
		fmt.Printf("Sent update %d: %v\n", i+1, update)

		res, err := stream.Recv()
		if err != nil {
			if err == io.EOF {
				fmt.Println("Stream closed by server.")
				break
			}
			log.Printf("Error receiving stream response %d: %v", i, err)
			break
		}
		fmt.Printf("Server acknowledged update %d. Success: %t, Message: %s\n", i+1, res.Success, res.Message)

		if i == len(updates)-2 { // Simulate cancellation after sending the 3rd update
			fmt.Println("Simulating client cancellation after 3rd update...")
			streamCancel()
			time.Sleep(100 * time.Millisecond) // Give server a moment to process cancellation
			break // Exit loop to stop sending
		}
		time.Sleep(50 * time.Millisecond) // Simulate some work
	}

	// Wait for the stream to close (due to cancellation or final update)
	_, err = stream.Recv()
	if err != nil && err != io.EOF {
		log.Printf("Stream error after sending: %v", err)
	} else {
		fmt.Println("Stream finished or cancelled.")
	}

	// 3. Retrieve final state
	fmt.Println("\n--- 3. Retrieving final state after streaming/cancellation ---")
	getStateRes, err := c.GetState(ctx, &pb.GetStateRequest{WorkflowId: workflowID})
	if err != nil {
		log.Fatalf("could not get state: %v", err)
	}

	if getStateRes.Found {
		fmt.Printf("Retrieved state for workflow %s (timestamp: %d):\n", workflowID, getStateRes.State.Timestamp)
		for k, v := range getStateRes.State.Data {
			fmt.Printf("  %s: %s\n", k, v)
		}
		// Verify consistency: the state should reflect the updates *before* cancellation,
		// but not the final update that was sent right before cancellation.
		fmt.Println("\nExpected state to reflect updates up to 'step: 3', but not 'step: 4' due to cancellation.")
		fmt.Printf("Current 'step': %s\n", getStateRes.State.Data["step"])
		fmt.Printf("Current 'progress': %s\n", getStateRes.State.Data["progress"])
		fmt.Printf("Current 'intermediate_result': %s (should be empty)\n", getStateRes.State.Data["intermediate_result"])
	} else {
		fmt.Printf("State for workflow %s not found.\n", workflowID)
	}

	// 4. Stream State Updates (successful completion)
	fmt.Println("\n--- 4. Streaming state updates with successful completion ---")
	streamCtx2, streamCancel2 := context.WithCancel(context.Background())
	defer streamCancel2() // Ensure context is cancelled
	stream2, err := c.StreamStateUpdate(streamCtx2)
	if err != nil {
		log.Fatalf("could not open stream 2: %v", err)
	}

	updates2 := []map[string]string{
		{"step": "5", "progress": "80%", "log": "finalizing"},
		{"step": "6", "progress": "100%", "status": "completed", "final_result": "success"},
	}

	for i, update := range updates2 {
		req := &pb.StreamStateUpdateRequest{
			WorkflowId: workflowID,
			Delta:      update,
			IsFinalUpdate: (i == len(updates2)-1), // Mark last update as final
		}

		err := stream2.Send(req)
		if err != nil {
			log.Printf("Error sending stream 2 update %d: %v", i, err)
			break
		}
		fmt.Printf("Sent update 2-%d: %v, IsFinal: %t\n", i+1, update, req.IsFinalUpdate)

		res, err := stream2.Recv()
		if err != nil {
			if err == io.EOF {
				fmt.Println("Stream 2 closed by server.")
				break
			}
			log.Printf("Error receiving stream 2 response %d: %v", i, err)
			break
		}
		fmt.Printf("Server acknowledged update 2-%d. Success: %t, Message: %s, CommittedTimestamp: %d\n", i+1, res.Success, res.Message, res.CommittedTimestamp)
		time.Sleep(50 * time.Millisecond)
	}

	// Wait for the stream to close (due to final update)
	finalRes, err := stream2.CloseAndRecv()
	if err != nil && err != io.EOF {
		log.Printf("Stream 2 error after CloseAndRecv: %v", err)
	} else if finalRes != nil {
		fmt.Printf("Stream 2 final response: Success: %t, Message: %s, CommittedTimestamp: %d\n", finalRes.Success, finalRes.Message, finalRes.CommittedTimestamp)
	}

	// 5. Retrieve final state after successful streaming
	fmt.Println("\n--- 5. Retrieving final state after successful streaming ---")
	getStateRes2, err := c.GetState(ctx, &pb.GetStateRequest{WorkflowId: workflowID})
	if err != nil {
		log.Fatalf("could not get state after successful stream: %v", err)
	}

	if getStateRes2.Found {
		fmt.Printf("Retrieved state for workflow %s (timestamp: %d):\n", workflowID, getStateRes2.State.Timestamp)
		for k, v := range getStateRes2.State.Data {
			fmt.Printf("  %s: %s\n", k, v)
		}
		fmt.Println("\nExpected state to reflect all updates up to 'step: 6' and 'final_result: success'.")
		fmt.Printf("Current 'step': %s\n", getStateRes2.State.Data["step"])
		fmt.Printf("Current 'progress': %s\n", getStateRes2.State.Data["progress"])
		fmt.Printf("Current 'final_result': %s (should be 'success')\n", getStateRes2.State.Data["final_result"])
	} else {
		fmt.Printf("State for workflow %s not found.\n", workflowID)
	}
}
