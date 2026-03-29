import socket
import threading
import os
import time
from fastapi import FastAPI
import uvicorn
import sys

# Ensure shared modules can be imported
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from shared.protocol import receive_message, send_message
from server.client_manager import ClientManager
from server.metadata_manager import MetadataManager

# Initialize centralized managers
client_manager = ClientManager()
metadata_manager = MetadataManager()

def handle_client_connection(conn, addr):
    """
    Handles an incoming TCP connection from a client.
    """
    print(f"[Server] Client connected from {addr}")
    try:
        while True:
            msg = receive_message(conn)
            if not msg:
                break
                
            msg_type = msg.get("type")
            
            if msg_type == "REGISTER":
                client_manager.register_client(msg["client_id"], addr[0], msg["port"])
                send_message(conn, {"status": "success", "message": "Registered."})
                
            elif msg_type == "HEARTBEAT":
                client_manager.update_heartbeat(msg["client_id"])
                
            elif msg_type == "UPLOAD_REQUEST":
                available_clients = client_manager.get_all_clients()
                success, data = metadata_manager.prepare_upload(msg["file_name"], msg["num_chunks"], available_clients)
                
                if success:
                    # Provide contact info (IP/Port) for assigned clients
                    assignments = {}
                    for chunk_id, assigned_cids in data["assignments"].items():
                        assignments[chunk_id] = [client_manager.get_client_info(cid) for cid in assigned_cids if client_manager.get_client_info(cid) is not None]
                    
                    send_message(conn, {
                        "status": "success", 
                        "chunk_ids": data["chunk_ids"], 
                        "assignments": assignments
                    })
                else:
                    send_message(conn, {"status": "error", "message": data})
                    
            elif msg_type == "DOWNLOAD_REQUEST":
                locations_info = metadata_manager.get_file_locations(msg["file_name"])
                if locations_info:
                    # Resolve client_ids back to routable IP/Port addresses
                    resolved_locations = {}
                    for chunk_id, cids in locations_info["locations"].items():
                        resolved_locations[chunk_id] = [client_manager.get_client_info(cid) for cid in cids if client_manager.get_client_info(cid) is not None]
                    
                    send_message(conn, {
                        "status": "success", 
                        "chunk_ids": locations_info["chunk_ids"], 
                        "locations": resolved_locations
                    })
                else:
                    send_message(conn, {"status": "error", "message": "File not found."})
                    
            elif msg_type == "LIST_FILES":
                files = metadata_manager.list_files()
                send_message(conn, {"status": "success", "files": files})
                
    except Exception as e:
        print(f"[Server] Error handling connection from {addr}: {e}")
    finally:
        conn.close()

def tcp_server_thread(port):
    """
    Background thread running the main TCP loop for the server.
    """
    server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    # Required for quick restarts
    server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    
    # Listen on all interfaces
    server_socket.bind(('0.0.0.0', port))
    server_socket.listen(10)
    print(f"[Server] TCP server listening on 0.0.0.0:{port}")
    
    while True:
        try:
            conn, addr = server_socket.accept()
            threading.Thread(target=handle_client_connection, args=(conn, addr), daemon=True).start()
        except Exception as e:
            print(f"[Server] Accept error: {e}")

def monitor_dead_clients():
    """
    Periodically checks for clients that missed heartbeats.
    """
    while True:
        dead = client_manager.remove_dead_clients()
        for d in dead:
            metadata_manager.handle_dead_client(d)
        time.sleep(5)

# --- FastAPI App for Render Health Check ---
app = FastAPI()

@app.get("/health")
def health_check():
    return {
        "status": "ok", 
        "clients_connected": len(client_manager.get_all_clients()),
        "files_indexed": len(metadata_manager.list_files())
    }

def run_server():
    # TCP port sets where the clients connect
    tcp_port = int(os.environ.get("TCP_PORT", 9000))
    # PORT is typically assigned by Render for HTTP
    http_port = int(os.environ.get("PORT", 10000))
    
    # Start TCP server in background
    threading.Thread(target=tcp_server_thread, args=(tcp_port,), daemon=True).start()
    
    # Start heartbeat monitor
    threading.Thread(target=monitor_dead_clients, daemon=True).start()
    
    # Start FastAPI HTTP server blocking in main thread
    print(f"[Server] HTTP health server starting on 0.0.0.0:{http_port}")
    uvicorn.run(app, host="0.0.0.0", port=http_port)

if __name__ == "__main__":
    run_server()
