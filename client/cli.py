import argparse
import os
import uuid
import sys

# Ensure shared modules can be imported
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from client.core import DistributedClient

def main():
    parser = argparse.ArgumentParser(description="Distributed File Storage Network Client")
    parser.add_argument("--port", type=int, default=5000, help="Local TCP port used to serve chunks to other peers")
    parser.add_argument("--storage_dir", type=str, default="data", help="Directory for storing fetched and shared file chunks")
    parser.add_argument("--server_ip", type=str, default="127.0.0.1", help="Target Central Server IP Address")
    parser.add_argument("--server_port", type=int, default=10000, help="Target Central Server TCP Port")
    parser.add_argument("--client_id", type=str, default=str(uuid.uuid4())[:8], help="Override randomly generated Client ID with custom string")
    
    args = parser.parse_args()
    
    print(f"Initializing distributed web client '{args.client_id}'...")
    
    # Instantiate the client 
    client = DistributedClient(
        client_id=args.client_id,
        storage_dir=args.storage_dir,
        port=args.port,
        server_ip=args.server_ip,
        server_port=args.server_port
    )
    
    print("\nSystem started. Type 'help' for available commands.")
    
    # Simple CLI loop
    while True:
        try:
            raw_input = input("\n[DFS] > ").strip()
            if not raw_input:
                continue
                
            parts = raw_input.split(maxsplit=1)
            cmd = parts[0].lower()
            arg = parts[1].strip("'\"") if len(parts) > 1 else ""
            
            if cmd == "register":
                client.register()
                
            elif cmd == "upload":
                if not arg:
                    print("Missing argument: Usage -> upload <file_path>")
                else:
                    client.upload(arg)
                    
            elif cmd == "download":
                if not arg:
                    print("Missing argument: Usage -> download <file_name>")
                else:
                    client.download(arg)
                    
            elif cmd == "list_files":
                client.list_files()
                
            elif cmd == "status":
                client.status()
                
            elif cmd == "help":
                print("Available Commands:")
                print("  register           - Link this client node with the central metadata server (required before actions)")
                print("  upload <file>      - Publish a local file to the distributed network")
                print("  download <file>    - Fetch a distributed file and compile it securely in locally")
                print("  list_files         - List all distributed files known to the central server")
                print("  status             - Show operational node diagnostics")
                print("  quit               - Disconnect gracefully")
                
            elif cmd in ["quit", "exit"]:
                print("Disconnecting node. Goodbye!")
                break
                
            else:
                print(f"Unknown command '{cmd}'. Type 'help' to review supported operations.")
                
        except (KeyboardInterrupt, EOFError):
            print("\nForce quitting terminal...")
            break
        except Exception as e:
            print(f"Error executing command: {e}")

if __name__ == "__main__":
    main()
