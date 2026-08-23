## Agentic Workflow State Manager (AWSM)

### The Real Problem and Who It Affects

Developers building robust, fault-tolerant agent orchestration layers often struggle with ensuring consistent state persistence, especially when streaming responses or handling cancellations in agentic workflows. This leads to data loss, corrupted states, or unexpected behavior, making it incredibly difficult to recover from failures or maintain a reliable user experience. This problem particularly impacts those creating complex multi-agent systems, long-running agentic tasks, or systems requiring strong guarantees around eventual consistency and resilience.

### Why This Project Shape/Stack Was Chosen

This prototype is implemented as a Go service with a gRPC interface.
*   **Go**: Go's strong concurrency primitives (goroutines, channels) are ideal for managing concurrent state updates and streaming, which are core requirements for agentic systems. Its performance characteristics are also well-suited for a backend service handling potentially high-volume state operations.
*   **gRPC**: gRPC provides efficient, strongly-typed communication, making it perfect for inter-service communication in a distributed agentic architecture. Its built-in support for streaming RPCs directly addresses the need for streaming state updates and handling cancellations robustly.
*   **Service Model**: Encapsulating state management in a dedicated service promotes separation of concerns, allowing agent orchestration layers to offload the complexities of consistent persistence and focus on agent logic.

This design ensures that state persistence and retrieval are atomic and consistent, even during streaming operations or workflow interruptions.

### Setup and Usage Instructions (Zero API Keys Required)

This project does not involve LLMs directly, as it focuses purely on the infrastructure layer for state management. Therefore, no API keys are needed.

1.  **Install Protocol Buffers Compiler**:
    You'll need `protoc` to compile the `.proto` files. Follow instructions at [https://grpc.io/docs/protoc-installation/](https://grpc.io/docs/protoc-installation/) or use your package manager (e.g., `brew install protobuf` on macOS, `sudo apt-get install protobuf-compiler` on Debian/Ubuntu).

2.  **Install Go**:
    If you don't have Go installed, download it from [https://golang.org/doc/install](https://golang.org/doc/install).

3.  **Clone the Repository**:
    ```bash
    git clone <this-repo-url>
    cd <this-repo-directory>
    ```

4.  **Generate Go gRPC Code**:
    ```bash
    go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
    go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest
    go mod tidy
    protoc --go_out=. --go_opt=paths=source_relative \
           --go-grpc_out=. --go-grpc_opt=paths=source_relative \
           proto/state_manager.proto
    ```
    This will generate `proto/state_manager.pb.go` and `proto/state_manager_grpc.pb.go`.

5.  **Run the State Manager Service**:
    ```bash
    go run main.go
    ```
    The service will start on `localhost:50051`.

6.  **Run the Client Example**:
    In a separate terminal:
    ```bash
    go run client/main.go
    ```
    This client demonstrates:
    *   Saving an initial state.
    *   Streaming incremental updates to the state.
    *   Handling a cancellation during streaming (simulated client-side).
    *   Retrieving the final, consistently persisted state after streaming/cancellation.

### Optional Real-LLM Adapter

This project is purely an infrastructure component for state management and does not directly interact with LLMs. Therefore, no LLM adapters are provided or necessary. It provides a robust backend for agentic systems, regardless of the specific LLMs they utilize.
