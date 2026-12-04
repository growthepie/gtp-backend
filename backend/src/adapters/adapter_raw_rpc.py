import time
from src.adapters.abstract_adapters import AbstractAdapterRaw
from src.adapters.rpc_funcs.funcs_backfill import check_and_record_missing_block_ranges, find_first_block_of_day, find_last_block_of_day, date_to_unix_timestamp, is_block_not_found_error
from queue import Queue, Empty
from threading import Thread, Lock
from src.adapters.rpc_funcs.utils import Web3CC, connect_to_gcs, check_db_connection, check_gcs_connection, get_latest_block, connect_to_node, fetch_and_process_range, load_4bytes_lookup
from datetime import datetime


class NodeAdapter(AbstractAdapterRaw):
    def __init__(self, adapter_params: dict, db_connector):
        """
        Initializes the NodeAdapter class with the given RPC configurations and database connector.

        Args:
            adapter_params (dict): Adapter parameters, including RPC configurations and chain.
            db_connector: Database connection object for interaction with the database.

        Raises:
            ValueError: If no RPC configurations are provided.
            ConnectionError: If connection to any RPC node fails.
        """
        super().__init__("RPC-Raw", adapter_params, db_connector)
        
        self.rpc_configs = adapter_params.get('rpc_configs', [])
        if not self.rpc_configs:
            raise ValueError("No RPC configurations provided.")
        
        self.rpc_stats = {rpc_config['url']: {'rows_loaded': 0, 'time_per_block': []} for rpc_config in self.rpc_configs}

        self.active_rpcs = set()  # Keep track of active RPC configurations
        self.rpc_timeouts = {}  # Track processing start times for timeout detection

        self.chain = adapter_params['chain']
        self.table_name = f'{self.chain}_tx'
        
        # Load 4bytes data
        # self.df_4bytes = load_4bytes_data()
        # self.four_byte_lookup = create_4byte_lookup(self.df_4bytes)
        # disk-backed sqlite lookup (~few MB RAM) instead of the 1.35 GB pickled dict; falls back to the pickle if missing
        self.four_byte_lookup = load_4bytes_lookup()

        print(f"Loaded {len(self.four_byte_lookup) if self.four_byte_lookup is not None else 0} 4byte entries for user ops processing")

        # Try to initialize Web3 connection with the provided RPC configs
        self.w3 = None
        for rpc_config in self.rpc_configs:
            try:
                self.w3 = Web3CC(rpc_config)
                print(f"Connected to RPC URL: {rpc_config['url']}")
                break
            except Exception as e:
                print(f"Failed to connect to RPC URL: {rpc_config['url']} with error: {e}")
        
        if self.w3 is None:
            raise ConnectionError("Failed to connect to any provided RPC node.")
        
        # Initialize GCS connection
        self.gcs_connection, self.bucket_name = connect_to_gcs()
            
    def extract_raw(self, load_params:dict):
        """
        Extracts raw transaction data by starting from a specific block and batch size.

        Args:
            load_params (dict): Dictionary containing block start and batch size parameters.

        Prints a message upon successful completion.
        """
        self.block_start = load_params['block_start']
        self.batch_size = load_params['batch_size']
        self.run(self.block_start, self.batch_size)
        print(f"FINISHED loading raw tx data for {self.chain}.")

    def update_rpc_stats(self, rpc_url, rows_loaded, time_taken):
        """
        Updates the statistics for a specific RPC URL.

        Args:
            rpc_url (str): The RPC URL to update stats for.
            rows_loaded (int): Number of rows loaded during the process.
            time_taken (float): Time taken to process the block range.
        """
        if rows_loaded is None:
            rows_loaded = 0
        if rpc_url in self.rpc_stats:
            self.rpc_stats[rpc_url]['rows_loaded'] += rows_loaded
            self.rpc_stats[rpc_url]['time_per_block'].append(time_taken)

    def log_stats(self):
        """
        Logs the collected stats for each RPC, including the number of workers and TPS (transactions per second).
        """
        print("===== RPC Statistics =====")
        for rpc_url, stats in self.rpc_stats.items():
            # Retrieve the number of workers from rpc_configs
            workers = next((rpc['workers'] for rpc in self.rpc_configs if rpc['url'] == rpc_url), None)
            
            # Calculate total time and TPS
            total_time = sum(stats['time_per_block'])
            avg_time = total_time / len(stats['time_per_block']) if stats['time_per_block'] else 0
            tps = stats['rows_loaded'] / total_time if total_time > 0 else 0
            
            # Log the stats
            print(f"RPC URL: {rpc_url}")
            print(f"  - Total Rows Loaded: {stats['rows_loaded']}")
            print(f"  - Average Time Per Block Range: {avg_time:.2f} seconds")
            print(f"  - Number of Workers: {workers}")
            print(f"  - Transactions Per Second (TPS): {tps:.2f}")
        print("==========================")
    
    def check_and_kick_slow_rpcs(self, rpc_errors, error_lock, block_range_queue=None):
        """
        Checks for RPCs that are taking too long (>10 minutes) for a single block range.
        Kicks them out if there are other active RPCs available.
        
        Args:
            rpc_errors (dict): Dictionary tracking errors for each RPC configuration.
            error_lock (Lock): Thread lock to synchronize access to rpc_errors.
            block_range_queue (Queue): Optional queue to requeue in-flight ranges from kicked RPCs.
        """
        current_time = time.time()
        timeout_threshold = 300  # 5 minutes in seconds
        rpcs_to_kick = []
        
        # Check each RPC for timeouts
        for rpc_url, start_times in self.rpc_timeouts.items():
            if rpc_url not in self.active_rpcs:
                continue
                
            # Check if any block range has been processing for more than 10 minutes
            for block_range, start_time in start_times.items():
                if current_time - start_time > timeout_threshold:
                    # Only kick if there are other active RPCs
                    if len(self.active_rpcs) > 1:
                        rpcs_to_kick.append((rpc_url, block_range))
                        print(f"TIMEOUT DETECTED: {rpc_url} has been processing {block_range} for {(current_time - start_time):.1f}s (>{timeout_threshold}s)")
                    else:
                        print(f"TIMEOUT WARNING: {rpc_url} is slow ({(current_time - start_time):.1f}s) but it's the only active RPC")
        
        # Kick the slow RPCs
        with error_lock:
            for rpc_url, block_range in rpcs_to_kick:
                if rpc_url in self.active_rpcs:
                    print(f"KICKING SLOW RPC: Removing {rpc_url} due to timeout on {block_range}")
                    self.active_rpcs.discard(rpc_url)
                    # Remove from rpc_configs to prevent restart
                    self.rpc_configs = [rpc for rpc in self.rpc_configs if rpc['url'] != rpc_url]
                    
                    # Requeue all in-flight ranges from this kicked RPC
                    if rpc_url in self.rpc_timeouts and block_range_queue is not None:
                        for range_key in list(self.rpc_timeouts[rpc_url].keys()):
                            try:
                                start, end = map(int, range_key.split('-'))
                                block_range_queue.put((start, end))
                                print(f"REQUEUED: Block range {range_key} from kicked RPC {rpc_url}")
                            except ValueError:
                                print(f"WARNING: Could not parse block range {range_key} for requeue")
                    
                    # Clean up timeout tracking for this RPC
                    if rpc_url in self.rpc_timeouts:
                        del self.rpc_timeouts[rpc_url]
                    # Increment error count to ensure proper tracking
                    rpc_errors[rpc_url] = rpc_errors.get(rpc_url, 0) + 1000  # Large number to ensure removal

    def _get_latest_block_with_failover(self):
        """
        Retry fetching the latest block against the other configured RPCs when the
        currently selected client (self.w3) fails. self.w3 is picked once at init time
        based on a lightweight connectivity check, so it can still hit runtime issues
        (e.g. rate limiting) that check_and_kick_slow_rpcs/manage_threads never see,
        since those only run during the later multi-threaded block-range extraction.

        Returns:
            int: The latest block number from a working RPC, or None if all fail.
        """
        current_url = self.w3._w3.provider.endpoint_uri
        for rpc_config in self.rpc_configs:
            if rpc_config['url'] == current_url:
                continue
            try:
                candidate = Web3CC(rpc_config)
            except Exception as e:
                print(f"Failed to connect to RPC URL: {rpc_config['url']} with error: {e}")
                continue

            latest_block = get_latest_block(candidate)
            if latest_block is not None:
                print(f"Switched to RPC URL: {rpc_config['url']} after failure on {current_url}")
                self.w3 = candidate
                return latest_block

        return None

    def run(self, block_start, batch_size):
        """
        Runs the transaction extraction process, checking connections to the database and GCS.
        Fetches the latest block and enqueues block ranges for processing.

        Args:
            block_start (int/str): The block number to start processing, or 'auto' to start from the last processed block.
            batch_size (int): Number of blocks to process per batch.

        Raises:
            ConnectionError: If database or GCS connection is not established.
            ValueError: If the start block is higher than the latest block.
        """
        if not check_db_connection(self.db_connector):
            raise ConnectionError("Database is not connected.")
        else:
            print("Successfully connected to database.")

        # if not check_gcs_connection(self.gcs_connection):
        #     raise ConnectionError("GCS is not connected.")
        # else:
        #     print("Successfully connected to GCS.")

        latest_block = get_latest_block(self.w3)
        if latest_block is None:
            print(f"Could not fetch the latest block from {self.w3._w3.provider.endpoint_uri}, trying other configured RPCs.")
            latest_block = self._get_latest_block_with_failover()

        if latest_block is None:
            print("Could not fetch the latest block.")
            raise ValueError("Could not fetch the latest block.")

        if block_start == 'auto':
            block_start = self.db_connector.get_max_block(self.table_name)  
        else:
            block_start = int(block_start)

        if block_start > latest_block:
            raise ValueError("The start block cannot be higher than the latest block.")

        print(f"Running with start block {block_start} and latest block {latest_block}")

        # Initialize the block range queue
        block_range_queue = Queue()
        self.enqueue_block_ranges(block_start, latest_block, batch_size, block_range_queue)
        print(f"Enqueued {block_range_queue.qsize()} block ranges.")
        self.manage_threads(block_range_queue)     

    def enqueue_block_ranges(self, block_start, block_end, batch_size, queue):
        """
        Enqueues block ranges in the provided queue for parallel processing by worker threads.

        Args:
            block_start (int): Starting block number.
            block_end (int): Ending block number.
            batch_size (int): Size of block batches to enqueue.
            queue (Queue): The queue to enqueue block ranges.
        """
        for start in range(block_start, block_end + 1, batch_size):
            end = min(start + batch_size - 1, block_end)
            queue.put((start, end))

    def manage_threads(self, block_range_queue):
        """
        Manages worker threads to process the block ranges in parallel.
        Tracks and manages RPC configuration errors and thread lifecycle.

        Args:
            block_range_queue (Queue): Queue containing block ranges for processing.

        Starts the worker threads and a monitoring thread to oversee the process.
        """
        threads = []
        rpc_errors = {}  # Track errors for each RPC configuration
        error_lock = Lock()
        
        for rpc_config in self.rpc_configs:
            rpc_errors[rpc_config['url']] = 0
            self.active_rpcs.add(rpc_config['url'])  # Mark as active
            thread = Thread(target=lambda rpc=rpc_config: self.process_rpc_config(
                rpc, block_range_queue, rpc_errors, error_lock))
            thread.daemon = True
            threads.append((rpc_config['url'], thread))
            thread.start()
            print(f"Started thread for {rpc_config['url']}")

        # Start the monitoring thread with access to RPC configurations
        monitor_thread = Thread(target=self.monitor_workers, args=(
            threads, block_range_queue, self.rpc_configs, rpc_errors, error_lock))
        monitor_thread.start()
        print("Started monitoring thread.")
        
        monitor_thread.join()
        
        print("All worker and monitoring threads have completed.")

    def monitor_workers(self, threads, block_range_queue, rpc_configs, rpc_errors, error_lock):
        """
        Monitors active worker threads and block range processing, restarting workers if necessary.
        Ensures that workers continue processing as long as there are tasks.

        Args:
            threads (list): List of active worker threads.
            block_range_queue (Queue): Queue of block ranges for processing.
            rpc_configs (list): List of RPC configurations.
            rpc_errors (dict): Dictionary tracking errors per RPC configuration.
            error_lock (Lock): Thread lock to manage concurrent access to the error dictionary.
        """
        additional_threads = []
        while True:
            #active_threads = [thread for _, thread in threads if thread.is_alive()]
            active_threads = [(rpc_url, thread) for rpc_url, thread in threads if thread.is_alive() and rpc_url in self.active_rpcs]
            active_rpc_urls = [rpc_url for rpc_url, _ in active_threads]
            active = bool(active_threads)

            # Check if the block range queue is empty and no threads are active
            if block_range_queue.empty() and not active:
                print("DONE: All workers have stopped and the queue is empty.")
                break
            
            # Check if there are no more block ranges to process, but threads are still active
            if block_range_queue.qsize() == 0 and active:
                combined_rpc_urls = ", ".join(active_rpc_urls)
                print(f"...no more block ranges to process. Waiting for workers to finish. Active RPCs: {combined_rpc_urls}")
            else:
                print(f"====> Block range queue size: {block_range_queue.qsize()}. #Active threads: {len(active_threads)}")
                
            if not block_range_queue.empty() and not active:
                print("Detected unfinished tasks with no active workers. Restarting worker.")

                # Check if there are any active RPCs
                active_rpcs = [rpc_config for rpc_config in rpc_configs if rpc_config['url'] in self.active_rpcs]
                if not active_rpcs:
                    raise Exception("No active RPCs available. Stopping the DAG.")

                # Restart workers for all active RPCs, so one dead RPC can't block the re-queued ranges
                for rpc_config in active_rpcs:
                    print(f"Restarting workers for RPC URL: {rpc_config['url']}")
                    new_thread = Thread(target=lambda rpc=rpc_config: self.process_rpc_config(
                        rpc, block_range_queue, rpc_errors, error_lock))
                    new_thread.daemon = True
                    threads.append((rpc_config['url'], new_thread))
                    additional_threads.append((rpc_config['url'], new_thread))
                    new_thread.start()

            # Check for slow RPCs and kick them if necessary
            self.check_and_kick_slow_rpcs(rpc_errors, error_lock, block_range_queue)
            
            time.sleep(5)  # Sleep to avoid high CPU usage

        # Join all initial threads
        for rpc_url, thread in threads:
            if rpc_url in self.active_rpcs:
                thread.join()
                print(f"Thread for RPC URL has completed.")
            else:
                print(f"Skipping join for kicked RPC thread: {rpc_url}")

        # Join all additional threads if any were started
        for rpc_url, thread in additional_threads:
            if rpc_url in self.active_rpcs:
                thread.join()
                print("Additional worker thread has completed.")
            else:
                print(f"Skipping join for kicked additional thread: {rpc_url}")

        print("All worker and monitoring threads have completed.")
            
    def process_rpc_config(self, rpc_config, block_range_queue, rpc_errors, error_lock):
        """
        Processes a block range using a specific RPC configuration.
        Starts worker threads to handle block ranges and retries on RPC connection failure.

        Args:
            rpc_config (dict): RPC configuration used to connect to the node.
            block_range_queue (Queue): Queue containing block ranges to process.
            rpc_errors (dict): Dictionary tracking errors for each RPC configuration.
            error_lock (Lock): Thread lock to synchronize access to rpc_errors.
        """
        max_retries = 3
        retry_delay = 10
        attempt = 0

        # Try to connect to the node, with retries
        node_connection = None
        while attempt < max_retries:
            try:
                #print(f"Attempting to connect to {rpc_config['url']}, attempt {attempt + 1}")
                node_connection = connect_to_node(rpc_config)
                print(f"Successfully connected to {rpc_config['url']}")
                break
            except Exception as e:
                #print(f"Failed to connect to {rpc_config['url']}: {e}")
                attempt += 1
                if attempt >= max_retries:
                    # Remove from rotation, otherwise the monitor keeps restarting this RPC forever
                    print(f"Failed to connect to {rpc_config['url']} after {max_retries} attempts. Removing this RPC from rotation.")
                    with error_lock:
                        self.rpc_configs = [rpc for rpc in self.rpc_configs if rpc['url'] != rpc_config['url']]
                        self.active_rpcs.discard(rpc_config['url'])
                    return
                #print(f"Retrying in {retry_delay} seconds...")
                time.sleep(retry_delay)

        if not node_connection:
            return  # If the connection failed after retries, exit the function.

        workers = []
        for _ in range(rpc_config['workers']):
            worker = Thread(target=self.worker_task, args=(rpc_config, node_connection, block_range_queue, rpc_errors, error_lock))
            worker.daemon = True
            workers.append(worker)
            worker.start()

        for worker in workers:
            worker.join()
            if not worker.is_alive():
                print(f"Worker for {rpc_config['url']} has stopped.")
            
    def worker_task(self, rpc_config, node_connection, block_range_queue, rpc_errors, error_lock):
        """
        Performs the task of fetching and processing a block range using the specified RPC configuration.
        Requeues the block range if processing fails and tracks errors.

        Args:
            rpc_config (dict): RPC configuration for connecting to the blockchain node.
            node_connection: The node connection object.
            block_range_queue (Queue): Queue of block ranges to process.
            rpc_errors (dict): Dictionary to track RPC errors.
            error_lock (Lock): Lock for managing concurrent error tracking.
        """
        while rpc_config['url'] in self.active_rpcs and not block_range_queue.empty():
            block_range = None
            block_range_key = None
            rpc_url = rpc_config['url']
            
            try:
                block_range = block_range_queue.get(timeout=5)
                block_range_key = f"{block_range[0]}-{block_range[1]}"
                
                print(f"...processing block range {block_range_key} from {rpc_url}")

                # Track start time for timeout detection
                start_time = time.time()
                if rpc_url not in self.rpc_timeouts:
                    self.rpc_timeouts[rpc_url] = {}
                self.rpc_timeouts[rpc_url][block_range_key] = start_time

                # Fetch and process the block range
                rows_loaded = fetch_and_process_range(
                    block_range[0], block_range[1], self.chain, node_connection,
                    self.table_name, self.bucket_name,
                    self.db_connector, rpc_url, self.four_byte_lookup
                )

                # Calculate time taken for this block range
                time_taken = time.time() - start_time

                # Clean up timeout tracking for this block range
                if rpc_url in self.rpc_timeouts and block_range_key in self.rpc_timeouts[rpc_url]:
                    del self.rpc_timeouts[rpc_url][block_range_key]

                # Update RPC stats
                self.update_rpc_stats(rpc_url, rows_loaded, time_taken)

                print(f"SUCCESS: Processed block range {block_range_key} from {rpc_url}. "
                    f"Rows loaded: {rows_loaded}, Time taken: {time_taken:.2f}s")

            except Empty:
                print("DONE: no more blocks to process. Worker is shutting down.")
                return
            except Exception as e:
                # Clean up timeout tracking for this block range on error
                if block_range and rpc_url in self.rpc_timeouts and block_range_key in self.rpc_timeouts[rpc_url]:
                    del self.rpc_timeouts[rpc_url][block_range_key]
                
                with error_lock:
                    rpc_errors[rpc_config['url']] += 1  # Increment error count
                    # Check immediately if the RPC should be removed
                    if rpc_errors[rpc_config['url']] >= len([rpc['workers'] for rpc in self.rpc_configs if rpc['url'] == rpc_config['url']]):
                        print(f"All workers for {rpc_config['url']} failed. Removing this RPC from rotation.")
                        self.rpc_configs = [rpc for rpc in self.rpc_configs if rpc['url'] != rpc_config['url']]
                        self.active_rpcs.discard(rpc_config['url'])
                        # Clean up timeout tracking for this RPC
                        if rpc_config['url'] in self.rpc_timeouts:
                            del self.rpc_timeouts[rpc_config['url']]
                            
                if block_range:
                    print(f"ERROR: for {rpc_config['url']} on block range {block_range[0]}-{block_range[1]}: {e}")
                    block_range_queue.put(block_range)  # Re-queue the failed block range
                    print(f"RE-QUEUED: block range {block_range[0]}-{block_range[1]}")
                break
            finally:
                if block_range:
                    block_range_queue.task_done()

    def process_missing_blocks(self, missing_block_ranges, batch_size):
        """
        Processes missing block ranges by enqueuing them and managing threads for backfill.

        Args:
            missing_block_ranges (list): List of tuples representing missing block ranges.
            batch_size (int): Size of block batches to process at once.
        """
        block_range_queue = Queue()
        for start, end in missing_block_ranges:
            self.enqueue_block_ranges(start, end, batch_size, block_range_queue)
        self.manage_threads(block_range_queue)
    
    def fetch_block_transaction_count(self, w3, block_num):
        """
        Fetches the total number of transactions in a specific block.

        Args:
            w3: Web3 instance used to interact with the blockchain.
            block_num (int): Block number for which transaction count is retrieved.

        Returns:
            int: The number of transactions in the block.
        """
        try:
            block = w3.eth.get_block(block_num, full_transactions=False)
        except Exception as e:
            if self.chain.lower() == "zksync_era" and is_block_not_found_error(e):
                print(f"Skipping non-existent zkSync Era block {block_num} (0x{block_num:x}) while checking transactions: {e}")
                return 0
            raise
        return len(block['transactions'])

    def check_range_has_transactions(self, start, end, w3=None):
        """
        Efficiently checks if a block range contains any transactions.
        Small ranges (<=5 blocks) are checked block by block; larger ranges are sampled.

        Args:
            start (int): Starting block number.
            end (int): Ending block number.
            w3: Web3CC client to use (defaults to self.w3).

        Returns:
            bool: True if the range likely contains transactions, False if likely empty.

        Raises:
            Exception: if the RPC can't serve one of the checked blocks (callers decide how to fall back).
        """
        w3 = w3 or self.w3
        range_size = end - start + 1
        if range_size <= 5:
            blocks = range(start, end + 1)
        else:
            # Large range - sample up to 5 blocks strategically (first, 25%, middle, 75%, last)
            blocks = sorted({start, start + range_size // 4, start + range_size // 2, start + 3 * range_size // 4, end})
        for block_num in blocks:
            if self.fetch_block_transaction_count(w3, block_num) > 0:
                return True
        return False

    def filter_empty_ranges(self, ranges, max_rpc_fail_streak=3):
        """
        Drops missing ranges that contain no transactions, checking them in parallel
        across all configured RPCs (each worker thread has its own client; RPCs get
        max(workers, 2) threads since this is latency-bound, not throughput-bound).

        - A range that errors on one RPC is re-queued for another RPC.
        - An RPC that fails max_rpc_fail_streak ranges in a row is retired (rate limited,
          flaky, or can't serve older blocks).
        - A range that failed on every still-live RPC is kept (assume it has transactions).
        - If every RPC is retired, the unchecked rest is deferred: it stays missing in the
          DB and the next daily run (overlapping 3-day window) re-checks it. Assuming
          "has transactions" there would turn thousands of empty-block gaps (e.g. scroll)
          into single-block extractions.

        Returns:
            tuple: (ranges_to_backfill, deferred_ranges)
        """
        if not ranges:
            return [], []
        work = Queue()
        for r in ranges:
            work.put(r)

        workers = []
        for rpc_config in self.rpc_configs:
            n_threads = max(int(rpc_config.get('workers') or 1), 2)
            for _ in range(n_threads):
                try:
                    workers.append((rpc_config['url'], Web3CC(rpc_config)))
                except Exception as e:
                    print(f"Empty-range check: could not connect to {rpc_config['url']}: {e}")
                    break
        if not workers:
            print(f"WARNING: no RPC available for the empty-range check; deferring all {len(ranges)} ranges to the next run.")
            return [], list(ranges)

        all_urls = {url for url, _ in workers}
        lock = Lock()
        kept = []
        failed_on = {}  # range -> set of RPC urls it failed on
        fail_streak = {url: 0 for url in all_urls}
        retired = set()
        state = {'in_flight': 0, 'done': 0, 'empty': 0}
        total = len(ranges)
        started = time.time()

        def run_worker(url, w3):
            while True:
                with lock:
                    if url in retired:
                        return
                    try:
                        block_range = work.get_nowait()
                        state['in_flight'] += 1
                    except Empty:
                        if state['in_flight'] == 0:
                            return
                        block_range = None
                if block_range is None:
                    time.sleep(0.2)  # others still in flight and may re-queue
                    continue

                try:
                    has_transactions = self.check_range_has_transactions(block_range[0], block_range[1], w3)
                except Exception as e:
                    with lock:
                        failed = failed_on.setdefault(block_range, set())
                        failed.add(url)
                        fail_streak[url] += 1
                        if fail_streak[url] >= max_rpc_fail_streak and url not in retired:
                            retired.add(url)
                            print(f"Empty-range check: retiring {url} after {fail_streak[url]} failures in a row (last: {str(e)[:200]})")
                        if (all_urls - retired) - failed:
                            work.put(block_range)  # let another live RPC try
                        else:
                            print(f"Warning: no RPC could check range {block_range[0]}-{block_range[1]}; assuming it has transactions.")
                            kept.append(block_range)
                            state['done'] += 1
                        state['in_flight'] -= 1
                    continue

                with lock:
                    fail_streak[url] = 0
                    if has_transactions:
                        kept.append(block_range)
                    else:
                        state['empty'] += 1
                    state['done'] += 1
                    state['in_flight'] -= 1
                    if state['done'] % 2000 == 0:
                        print(f"Empty-range check: {state['done']}/{total} ranges checked ({time.time() - started:.0f}s)")

        threads = [Thread(target=run_worker, args=(url, w3), daemon=True) for url, w3 in workers]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        deferred = []
        while True:
            try:
                deferred.append(work.get_nowait())
            except Empty:
                break
        deferred.sort()

        print(f"Empty-range check done in {time.time() - started:.0f}s with {len(threads)} threads over {len(all_urls)} RPCs: "
              f"{state['empty']} empty, {len(kept)} to backfill, {len(deferred)} deferred.")
        if deferred:
            print(f"WARNING: all RPCs failed during the empty-range check; deferred {len(deferred)} unchecked ranges "
                  f"({deferred[0][0]}-{deferred[-1][1]}) to the next run.")
        return kept, deferred

    def backfill_missing_blocks(self, start_block, end_block, batch_size):
        """
        Identifies and backfills missing blocks by processing the appropriate block ranges.

        Args:
            start_block (int): The starting block number for backfill.
            end_block (int): The ending block number for backfill.
            batch_size (int): Number of blocks to process per batch.

        Filters out transaction-table ranges with no transactions. Ethereum block-header
        ranges are always processed, because downstream calculations can require headers
        even when the transaction table is already complete.
        """
        missing_tx_ranges = check_and_record_missing_block_ranges(self.db_connector, self.table_name, start_block, end_block)
        missing_header_ranges = []
        if self.chain.lower() == "ethereum":
            missing_header_ranges = check_and_record_missing_block_ranges(
                self.db_connector,
                f"{self.chain.lower()}_blocks",
                start_block,
                end_block,
                block_column="number",
            )

        if not missing_tx_ranges and not missing_header_ranges:
            print("No missing block ranges found.")
            return
        print(f"Found {len(missing_tx_ranges)} missing transaction ranges.")
        print(f"Found {len(missing_header_ranges)} missing ethereum block-header ranges.")
        print("Filtering transaction ranges with 0 transactions...")
        filtered_ranges, _deferred = self.filter_empty_ranges(missing_tx_ranges)

        filtered_ranges.extend(missing_header_ranges)
        filtered_ranges = self.merge_block_ranges(filtered_ranges)

        if len(filtered_ranges) == 0:
            print("No missing ranges to process after filtering.")
            return
        
        print(f"After filtering: {len(filtered_ranges)} ranges to process.")
        print("Backfilling missing blocks")
        print("Missing block ranges:")
        for start, end in filtered_ranges:
            print(f"{start}-{end}")
        self.process_missing_blocks(filtered_ranges, batch_size)

    @staticmethod
    def merge_block_ranges(ranges):
        if not ranges:
            return []

        sorted_ranges = sorted(ranges)
        merged = [sorted_ranges[0]]

        for start, end in sorted_ranges[1:]:
            prev_start, prev_end = merged[-1]
            if start <= prev_end + 1:
                merged[-1] = (prev_start, max(prev_end, end))
            else:
                merged.append((start, end))

        return merged
            
    def backfill_date_range(self, start_date, end_date, batch_size):
        """
        Backfills data for a specified date range without checking for missing blocks.

        Args:
            start_date (str): The start date for backfill in the format 'YYYY-MM-DD'.
            end_date (str): The end date for backfill in the format 'YYYY-MM-DD'.
            batch_size (int): Number of blocks to process per batch.

        Raises:
            ValueError: If the date range is invalid or blocks cannot be found.
        """
        # Parse and validate dates
        try:
            start_date_obj = datetime.strptime(start_date, "%Y-%m-%d")
            end_date_obj = datetime.strptime(end_date, "%Y-%m-%d")
        except ValueError as e:
            raise ValueError(f"Invalid date format: {e}")

        if start_date_obj > end_date_obj:
            raise ValueError("Start date must be earlier than end date.")

        # Convert dates to Unix timestamps
        start_timestamp = date_to_unix_timestamp(
            start_date_obj.year, start_date_obj.month, start_date_obj.day
        )
        end_timestamp = date_to_unix_timestamp(
            end_date_obj.year, end_date_obj.month, end_date_obj.day
        )

        # Find the first and last blocks for the given date range
        print(f"Finding blocks for date range: {start_date} to {end_date}...")
        start_block = find_first_block_of_day(self.w3, start_timestamp)
        end_block = find_last_block_of_day(self.w3, end_timestamp)

        print(f"Start block: {start_block}, End block: {end_block}")

        if start_block > end_block:
            raise ValueError("No blocks found in the specified date range.")

        # Enqueue block ranges and process
        block_range_queue = Queue()
        self.enqueue_block_ranges(start_block, end_block, batch_size, block_range_queue)
        print(f"Enqueued {block_range_queue.qsize()} block ranges for backfill.")
        self.manage_threads(block_range_queue)
