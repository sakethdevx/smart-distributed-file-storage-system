import threading
import uuid
import random

class MetadataManager:
    """
    Manages the metadata for the distributed file system, handling where 
    files are stored and which chunks belong to which clients.
    """
    def __init__(self):
        self.files = {}  # file_name -> list of block/chunk ids
        self.chunks = {}  # chunk_id -> list of client_ids storing the chunk
        self.lock = threading.Lock()
        
        # We aim to keep 2 replicas of every chunk
        self.REPLICATION_FACTOR = 2

    def prepare_upload(self, file_name, num_chunks, available_clients):
        """
        Allocates chunk IDs and assigns them to available clients for uploading.
        """
        with self.lock:
            if file_name in self.files:
                return False, "File already exists on the network."
            
            if not available_clients:
                return False, "No clients are currently available to store the file."

            # Generate unique IDs for each chunk
            chunk_ids = [str(uuid.uuid4()) for _ in range(num_chunks)]
            self.files[file_name] = chunk_ids
            
            chunk_assignments = {}
            for chunk_id in chunk_ids:
                # Assign this chunk to REPLICATION_FACTOR clients maximum
                num_replicas = min(self.REPLICATION_FACTOR, len(available_clients))
                assigned_clients = random.sample(available_clients, num_replicas)
                
                self.chunks[chunk_id] = assigned_clients
                chunk_assignments[chunk_id] = assigned_clients
                
            return True, {
                "chunk_ids": chunk_ids,
                "assignments": chunk_assignments
            }

    def get_file_locations(self, file_name):
        """
        Retrieves the locations indicating which clients hold which chunks of a file.
        """
        with self.lock:
            if file_name not in self.files:
                return None
            
            chunk_ids = self.files[file_name]
            locations = {}
            for chunk_id in chunk_ids:
                # Return the list of client_ids storing the requested chunk
                locations[chunk_id] = self.chunks.get(chunk_id, [])
                
            return {
                "chunk_ids": chunk_ids,
                "locations": locations
            }

    def handle_dead_client(self, client_id):
        """
        Removes a dead client from all metadata assignments.
        """
        with self.lock:
            for chunk_id, assigned_clients in self.chunks.items():
                if client_id in assigned_clients:
                    assigned_clients.remove(client_id)

    def list_files(self):
        """
        Returns all known files in the distributed system.
        """
        with self.lock:
            return list(self.files.keys())
