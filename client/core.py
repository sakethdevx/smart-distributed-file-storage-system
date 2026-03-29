import socket
import threading
import time
import os
import math
import shutil
import json
import websocket

import sys
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from client.chunk_handler import ChunkHandlerServer, send_chunk_to_peer, get_chunk_from_peer, delete_chunk_from_peer

CHUNK_SIZE = 1024 * 1024  # 1MB chunk size

class DistributedClient:
    """
    Main client class that connects to the central server for metadata
    and controls the upload/download process to/from peer nodes.
    """
    def __init__(self, storage_dir="storage/default", server_ip="smart-distributed-file-storage-system.onrender.com", server_port=10000, peer_ip="127.0.0.1"):
        self.storage_dir = storage_dir
        self.server_ip = server_ip
        self.server_port = server_port
        self.peer_ip = peer_ip
        
        # Start background TCP Server on an automatically allocated free OS port
        self.chunk_server = ChunkHandlerServer(0, storage_dir)
        self.port = self.chunk_server.port
        self.chunk_server.start()
        
        # Attempt to load persistent client_id securely from disk
        self.client_id = None
        self.id_file = os.path.join(storage_dir, ".client_id")
        if os.path.exists(self.id_file):
            try:
                with open(self.id_file, "r") as f:
                    self.client_id = f.read().strip()
            except Exception:
                pass

    def _connect_to_server(self):
        """Helper to establish a short-lived WebSocket connection to central server."""
        # Detect if we should use secure WSS for Render or local WS
        scheme = "wss" if "onrender.com" in self.server_ip else "ws"
        # If testing locally, map to internal router port
        target_port = 10000 if self.server_ip == "127.0.0.1" and self.server_port == 9000 else self.server_port
        
        # If pointing to Render's root URL directly, ignore explicit HTTP ports if passed 9000 since Render proxies to 10000 implicitly
        if scheme == "wss":
            url = f"{scheme}://{self.server_ip}/ws"
        else:
            url = f"{scheme}://{self.server_ip}:{target_port}/ws"
            
        ws = websocket.create_connection(url, timeout=10)
        return ws

    def _send_ws(self, ws, payload):
        ws.send(json.dumps(payload))

    def _recv_ws(self, ws):
        resp = ws.recv()
        return json.loads(resp) if resp else None

    def register(self):
        try:
            ws = self._connect_to_server()
            
            payload = {
                "type": "REGISTER",
                "port": self.port,
                "ip": self.peer_ip
            }
            if self.client_id:
                payload["client_id"] = self.client_id
                
            self._send_ws(ws, payload)
            resp = self._recv_ws(ws)
            ws.close()
            
            if resp and resp.get("status") == "success":
                assigned_id = resp.get("client_id")
                if assigned_id and assigned_id != self.client_id:
                    self.client_id = assigned_id
                    os.makedirs(self.storage_dir, exist_ok=True)
                    with open(self.id_file, "w") as f:
                        f.write(self.client_id)
                        
                print(f"[Client] Registered as {self.client_id} (P2P Port: {self.port})")
                threading.Thread(target=self._heartbeat_loop, daemon=True).start()
                return True
            else:
                print(f"[Client] Failed to register: {resp.get('message', 'Unknown Error')}")
                return False
        except Exception as e:
            print(f"[Client] Registration server connection error: {e}")
            return False

    def _heartbeat_loop(self):
        """Sends periodic heartbeats so server doesn't mark us dead."""
        while True:
            time.sleep(5)
            try:
                ws = self._connect_to_server()
                self._send_ws(ws, {
                    "type": "HEARTBEAT",
                    "client_id": self.client_id
                })
                ws.close()
            except Exception:
                pass 

    def upload(self, file_path, target_name=None):
        """Splits a file into chunks and uploads them directly to available peer clients."""
        if not os.path.exists(file_path):
            print(f"Error: File '{file_path}' not found.")
            return
            
        file_size = os.path.getsize(file_path)
        num_chunks = math.ceil(file_size / CHUNK_SIZE) if file_size > 0 else 1
        file_name = target_name if target_name else os.path.basename(file_path)
        
        print(f"Uploading '{file_name}': {file_size} bytes, {num_chunks} chunks.")
        
        try:
            # 1. Ask Server for Chunk Target Allocations via WebSockets
            ws = self._connect_to_server()
            self._send_ws(ws, {
                "type": "UPLOAD_REQUEST",
                "file_name": file_name,
                "num_chunks": num_chunks
            })
            resp = self._recv_ws(ws)
            ws.close()
            
            if not resp or resp.get("status") != "success":
                err_msg = str(resp.get("message", resp))
                if "already exists" in err_msg.lower():
                    choice = input(f"\n[!] The file '{file_name}' already exists on the network!\nWould you like to keep a duplicate with an automatically modified name? (y/n): ").strip().lower()
                    if choice == 'y':
                        import re
                        name, ext = os.path.splitext(file_name)
                        # Increment existing parenthesis format or add (1)
                        match = re.search(r'\s\((\d+)\)$', name)
                        if match:
                            num = int(match.group(1)) + 1
                            new_name = f"{name[:match.start()]} ({num}){ext}"
                        else:
                            new_name = f"{name} (1){ext}"
                            
                        print(f"\nRenaming to '{new_name}' and retrying...")
                        return self.upload(file_path, target_name=new_name)
                    else:
                        print("Upload cancelled.")
                        return
                        
                print("Upload request denied:", err_msg)
                return
                
            assignments = resp["assignments"]
            chunk_ids = resp["chunk_ids"]
            
            # 2. Read file chunk by chunk, dispatch upload TCP threads to P2P targets
            with open(file_path, "rb") as f:
                for idx, chunk_id in enumerate(chunk_ids):
                    chunk_data = f.read(CHUNK_SIZE)
                    if not chunk_data:
                        chunk_data = b""

                    locations = assignments.get(chunk_id, [])
                    if not locations:
                        print(f"Warning: Replicating to 0 nodes. No locations provided for chunk {chunk_id}.")
                        continue
                        
                    print(f"Uploading chunk {idx + 1}/{num_chunks} to {len(locations)} peers...")
                    
                    # Upload concurrently to all replicas using raw TCP chunk_handler logic
                    threads = []
                    for loc in locations:
                        t = threading.Thread(
                            target=send_chunk_to_peer, 
                            args=(loc['ip'], loc['port'], chunk_id, chunk_data)
                        )
                        t.start()
                        threads.append(t)
                        
                    for t in threads:
                        t.join()
                        
            print("Upload complete!")
        except Exception as e:
            print(f"Upload Server Communication Error: {e}")

    def download(self, file_name, output_dir="."):
        """Retrieves chunk target IP/Ports from Server, parallel downloads them to disk P2P"""
        os.makedirs(output_dir, exist_ok=True)
        try:
            # 1. Ask Server where chunks are located
            ws = self._connect_to_server()
            self._send_ws(ws, {
                "type": "DOWNLOAD_REQUEST",
                "file_name": file_name
            })
            resp = self._recv_ws(ws)
            ws.close()
            
            if not resp or resp.get("status") != "success":
                print("Download request failed:", resp.get("message", resp))
                return
                
            chunk_ids = resp["chunk_ids"]
            locations = resp["locations"]
            
            output_file = os.path.join(output_dir, file_name)
            temp_dir = os.path.join(output_dir, f".{file_name}_parts")
            os.makedirs(temp_dir, exist_ok=True)
            
            lock = threading.Lock()
            downloaded_chunks = []
            
            def download_worker(c_id, locs):
                chunk_path = os.path.join(temp_dir, c_id)
                if os.path.exists(chunk_path) and os.path.getsize(chunk_path) > 0:
                    with lock:
                        downloaded_chunks.append(c_id)
                    return
                
                # Fetch TCP chunk from Peer directly
                for loc in locs:
                    data = get_chunk_from_peer(loc['ip'], loc['port'], c_id)
                    if data is not None:
                        with open(chunk_path, "wb") as f:
                            f.write(data)
                        with lock:
                            downloaded_chunks.append(c_id)
                        return
                        
                print(f"Failed to fetch chunk {c_id} from any peer.")

            print(f"Downloading {len(chunk_ids)} chunks...")
            
            threads = []
            for chunk_id in chunk_ids:
                locs = locations.get(chunk_id, [])
                t = threading.Thread(target=download_worker, args=(chunk_id, locs))
                t.start()
                threads.append(t)
                
            for t in threads:
                t.join()
                
            if len(downloaded_chunks) != len(chunk_ids):
                print(f"Error: Download incomplete ({len(downloaded_chunks)}/{len(chunk_ids)} chunks). Run again to resume.")
                return
                
            print(f"All chunks downloaded. Reconstructing '{file_name}'...")
            
            with open(output_file, "wb") as f_out:
                for chunk_id in chunk_ids:
                    chunk_path = os.path.join(temp_dir, chunk_id)
                    with open(chunk_path, "rb") as f_in:
                        f_out.write(f_in.read())
                        
            print(f"Successfully downloaded to {output_file}")
            shutil.rmtree(temp_dir)
            
        except Exception as e:
            print(f"Download Error: {e}")

    def list_files(self):
        try:
            ws = self._connect_to_server()
            self._send_ws(ws, {
                "type": "LIST_FILES"
            })
            resp = self._recv_ws(ws)
            ws.close()
            
            if resp and resp.get("status") == "success":
                files = resp["files"]
                if not files:
                    print("No files available on the network.")
                else:
                    print(f"Network Files ({len(files)}):")
                    for f in files:
                        print(f" - {f}")
            else:
                print("Error listing files:", resp)
        except Exception as e:
            print(f"Error connecting to WS server for file list: {e}")

    def status(self):
        import glob
        print(f"--- Client {self.client_id} Status ---")
        print(f"Storage Dir  : {self.storage_dir}")
        print(f"Peer Port    : {self.port}")
        
        chunks = glob.glob(os.path.join(self.storage_dir, "*"))
        print(f"Chunks Stored: {len(chunks)}")
        
        disk_usage = sum(os.path.getsize(f) for f in chunks if os.path.isfile(f))
        print(f"Space Used   : {disk_usage / (1024*1024):.2f} MB")

    def delete(self, file_name):
        """
        Orchestrates deleting a file globally. It first proves ownership to the Central Hub,
        then upon authorization, receives a ledger of all actively connected peers holding those chunks,
        and manually issues raw TCP signals commanding them to wipe their physical disks.
        """
        if not self.client_id:
            print("[Client] Must register first.")
            return

        print(f"Requesting global deletion of '{file_name}'...")
        try:
            ws = self._connect_to_server()
            self._send_ws(ws, {
                "type": "DELETE_REQUEST",
                "file_name": file_name,
                "client_id": self.client_id
            })
            resp = self._recv_ws(ws)
            ws.close()
            
            if not resp or resp.get("status") != "success":
                print("Deletion denied:", resp.get("message", "Unknown Error"))
                return
                
            print(f"Metadata securely erased! {resp.get('message', '')}")
            locations = resp.get("locations", {})
            if not locations:
                return

            print("Initiating P2P physical disk chunk purging...")
            
            def wipe_chunk(chunk_id, peers):
                for peer in peers:
                    success = delete_chunk_from_peer(peer["ip"], peer["port"], chunk_id)
                    if success:
                        print(f" -> Successfully wiped chunk {chunk_id[:8]}... from peer {peer['ip']}:{peer['port']}")
            
            threads = []
            for chunk_id, peers in locations.items():
                if peers:
                    t = threading.Thread(target=wipe_chunk, args=(chunk_id, peers))
                    t.start()
                    threads.append(t)
                    
            for t in threads:
                t.join()
                
            print(f"Process complete. '{file_name}' and all valid online chunks were destroyed natively.")
            
        except Exception as e:
            print(f"Deletion sequence error: {e}")
