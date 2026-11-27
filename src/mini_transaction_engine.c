#include<mintxengine/mini_transaction_engine.h>

#include<mintxengine/mini_transaction_engine_util.h>

#include<mintxengine/dirty_page_table_entry.h>

#include<mintxengine/callbacks_bufferpool.h>
#include<mintxengine/callbacks_wale.h>
#include<mintxengine/wal_list_utils.h>
#include<mintxengine/mini_transaction_engine_checkpointer_util.h>
#include<mintxengine/mini_transaction_engine_recovery_util.h>

#include<posixutils/pthread_cond_utils.h>

#define MINIMUM_CHECKPOINTER_PERIOD UINT64_C(5000000) // checkpoint period no lesser than 5 seconds

#define MINIMUM_WAL_FILE_SIZE UINT64_C(  1000000) // minimum wale file size is 1 MB

#define MAXIMUM_WAL_FILE_SIZE UINT64_C(1000000000) // maximum wale file size is 1 GB

#define MINIMUM_BUFFERPOOL_FLUSH_PERIOD UINT64_C(4000000) // db file must be flushed and fsync-ed atleast every 4 seconds

#define MINIMUM_WAL_FLUSH_TIMEOUT_PERIOD UINT64_C(100) // timeout for wal flush in microseconds

#define MINIMUM_BUFFERPOOL_FRAME_COUNT 2
#define MINIMUM_WALE_FRAME_COUNT 1

void initialize_mini_transaction_engine(mini_transaction_engine* mte, const char* database_file_name, uint32_t page_size, uint32_t page_id_width, uint32_t log_sequence_number_width, uint64_t bufferpool_frame_count, uint64_t wale_append_only_buffer_block_count, uint64_t latch_wait_timeout_in_microseconds, uint64_t write_lock_wait_timeout_in_microseconds, uint64_t checkpointing_period_in_microseconds, uint64_t checkpointing_LSN_diff_in_bytes, uint64_t max_wal_file_size_in_bytes)
{
	if(!is_valid_page_size(page_size))
	{
		printf("ISSUE :: page_size invalidated by tuplestore\n");
		exit(-1);
	}

	// initialize everything that does not need resource allocation first
	mte->database_file_name = database_file_name;
	pthread_mutex_init(&(mte->global_lock), NULL);
	mte->bufferpool_frame_count = bufferpool_frame_count;
	mte->wale_append_only_buffer_block_count = wale_append_only_buffer_block_count;
	mte->flushedLSN = INVALID_LOG_SEQUENCE_NUMBER;
	mte->checkpointLSN = INVALID_LOG_SEQUENCE_NUMBER;
	pthread_cond_init_with_monotonic_clock(&(mte->wait_for_flushedLSN_advancement));
	mte->thread_counter_waiting_for_wal_flush = 0;
	mte->thread_counter_performing_wal_flush = 0;
	initialize_rwlock(&(mte->manager_lock), &(mte->global_lock));
	pthread_cond_init_with_monotonic_clock(&(mte->conditional_to_wait_for_execution_completion));
	mte->latch_wait_timeout_in_microseconds = latch_wait_timeout_in_microseconds;
	mte->write_lock_wait_timeout_in_microseconds = write_lock_wait_timeout_in_microseconds;
	mte->checkpointing_LSN_diff_in_bytes = checkpointing_LSN_diff_in_bytes;
	mte->max_wal_file_size_in_bytes = max_wal_file_size_in_bytes;
	mte->shutdown_called = 0;
	pthread_mutex_init(&(mte->database_expansion_lock), NULL);
	mte->is_in_recovery_mode = 0;
	pthread_mutex_init(&(mte->recovery_mode_lock), NULL);

	// with less than 2 buffers in bufferpool you can not redo all types of log records
	// with less than 1 buffer in append only buffers of writer WALe, no log records can be appended
	if(mte->bufferpool_frame_count < MINIMUM_BUFFERPOOL_FRAME_COUNT || mte->wale_append_only_buffer_block_count < MINIMUM_WALE_FRAME_COUNT)
	{
		printf("ISSUE :: buffer frames too low or WAL append buffer too small\n");
		exit(-1);
	}

	// latch and lock wait timeouts can not be 0, checkpointing period must be more than a second
	if(mte->latch_wait_timeout_in_microseconds == 0 || mte->write_lock_wait_timeout_in_microseconds == 0 || checkpointing_period_in_microseconds < MINIMUM_CHECKPOINTER_PERIOD)
	{
		printf("ISSUE :: timeouts for locks/latches and time-periods for checkpointer too low\n");
		exit(-1);
	}

	// adding checks to ensure the limits of the mini transaction engine
	if(mte->checkpointing_LSN_diff_in_bytes < MINIMUM_WAL_FILE_SIZE || mte->max_wal_file_size_in_bytes > MAXIMUM_WAL_FILE_SIZE)
	{
		printf("ISSUE :: checkpointing WAL file size and max wal file size do not satisfy the ranges expected\n");
		exit(-1);
	}

	if(!initialize_mini_transaction_table(&(mte->writer_mini_transactions), mte->bufferpool_frame_count))
	{
		printf("ISSUE :: unable to initialize an internal hashmap\n");
		exit(-1);
	}
	initialize_linkedlist(&(mte->reader_mini_transactions), offsetof(mini_transaction, enode));

	if(!initialize_dirty_page_table(&(mte->dirty_page_table), mte->bufferpool_frame_count))
	{
		printf("ISSUE :: unable to initialize an internal hashmap\n");
		exit(-1);
	}

	// initialize wal zlib compression zstream cache as recovery might need this, so do this right away
	{
		init_zstream_cache(&(mte->zstrms));
	}

	int recovery_required = 0;

	if(open_block_file(&(mte->database_block_file), mte->database_file_name, 0))
	{
		if(!read_from_first_block(&(mte->database_block_file), &(mte->stats)))
		{
			printf("ISSUE :: unable to read first block of database file\n");
			exit(-1);
		}

		if(mte->stats.page_size % get_block_size_for_block_file(&(mte->database_block_file)) ||
			(page_size != 0 && page_size != mte->stats.page_size) || (page_id_width != 0 && page_id_width != mte->stats.page_id_width) || (log_sequence_number_width != 0 && log_sequence_number_width != mte->stats.log_sequence_number_width))
		{
			printf("ISSUE :: page_size, page_id_width, and log_sequence_number_width, do not seem right for this database file and WAL files\n");
			exit(-1);
		}

		// initialize user_stats
		mte->database_page_count = (get_total_size_for_block_file(&(mte->database_block_file)) - get_block_size_for_block_file(&(mte->database_block_file))) / mte->stats.page_size;
		mte->user_stats = get_mini_transaction_engine_user_stats(&(mte->stats), get_block_size_for_block_file(&(mte->database_block_file)));
		if(mte->database_page_count > mte->user_stats.max_page_count)
		{
			printf("ISSUE :: got too high database file page count\n");
			exit(-1);
		}

		// initialize bufferpool
		if(!initialize_bufferpool(&(mte->bufferpool_handle), mte->bufferpool_frame_count, &(mte->global_lock), get_page_io_ops_for_bufferpool(mte), can_be_flushed_to_disk_for_bufferpool, was_written_to_disk_for_bufferpool, was_everything_flushed_to_disk_for_bufferpool, mte, min(checkpointing_period_in_microseconds * 0.3, MINIMUM_BUFFERPOOL_FLUSH_PERIOD), max(mte->bufferpool_frame_count * 0.3, 1)))
		{
			printf("ISSUE :: could not start bufferpool for the database\n");
			exit(-1);
		}

		// initialize wa_list
		if(!initialize_wal_list(mte))
		{
			printf("ISSUE :: could not start some or more WALe for WAL files\n");
			exit(-1);
		}

		recovery_required = 1;
		if(are_equal_uint256(mte->flushedLSN, INVALID_LOG_SEQUENCE_NUMBER)) // edge case check, if the flushedLSN is INVALID, then there are no logs to recover
		{
			printf("NOTE :: there are no logs to recover the database\n");
			recovery_required = 0;
		}
	}
	else if(create_and_open_block_file(&(mte->database_block_file), mte->database_file_name, 0))
	{
		if(page_size % get_block_size_for_block_file(&(mte->database_block_file)) ||
			page_id_width == 0 || page_id_width > 8 || log_sequence_number_width == 0 || log_sequence_number_width > 32)
		{
			printf("ISSUE :: page_size, page_id_width, and log_sequence_number_width, do not seem right for creating database file and WAL files\n");
			exit(-1);
		}

		mte->stats.page_size = page_size;
		mte->stats.page_id_width = page_id_width;
		mte->stats.log_sequence_number_width = log_sequence_number_width;
		if(!write_to_first_block(&(mte->database_block_file), &(mte->stats)))
		{
			printf("ISSUE :: unable to write to first block of database file\n");
			exit(-1);
		}

		// initialize user_stats
		mte->database_page_count = 0;
		mte->user_stats = get_mini_transaction_engine_user_stats(&(mte->stats), get_block_size_for_block_file(&(mte->database_block_file)));

		// initialize bufferpool
		if(!initialize_bufferpool(&(mte->bufferpool_handle), mte->bufferpool_frame_count, &(mte->global_lock), get_page_io_ops_for_bufferpool(mte), can_be_flushed_to_disk_for_bufferpool, was_written_to_disk_for_bufferpool, was_everything_flushed_to_disk_for_bufferpool, mte, min(checkpointing_period_in_microseconds * 0.3, MINIMUM_BUFFERPOOL_FLUSH_PERIOD), max(mte->bufferpool_frame_count * 0.3, 1)))
		{
			printf("ISSUE :: could not start bufferpool for the new database file\n");
			exit(-1);
		}

		// initialize wa_list
		if(!create_new_wal_list(mte))
		{
			printf("ISSUE :: could not start first WALe for WAL files\n");
			exit(-1);
		}
	}
	else
	{
		printf("ISSUE :: could neither create or open the database file\n");
		exit(-1);
	}

	// recovery redo and undo will need to fix/change hints if there is anything related to allocation/deallocation in the wal
	{
		char* hints_file_name = malloc(strlen(database_file_name) + 10);
		sprintf(hints_file_name, "%s_hints", database_file_name);
		mte->page_allocation_suggester = get_new_page_allocation_hints(32 /* 32 maximum hints pages to buffer, any thing more is overkill it only has 5 levels in the tree */, hints_file_name, 100 /* batch 100 writes*/, 1000 /* max result may query 1000 reads*/);
		free(hints_file_name);
		if(mte->page_allocation_suggester == NULL)
		{
			printf("ISSUE :: could not start page_allocation_hints module\n");
			exit(-1);
		}
	}

	if(recovery_required)
	{
		// put the mini transaction engine in recovery mode
		pthread_mutex_lock(&(mte->recovery_mode_lock));
		mte->is_in_recovery_mode = 1;
		pthread_mutex_unlock(&(mte->recovery_mode_lock));

		// all recovery function here
		printf("NOTE :: performing recovery from checkpointLSN = "); print_uint256(mte->checkpointLSN); printf(" until flushedLSN = "); print_uint256(mte->flushedLSN); printf("\n");
		recover(mte);

		// recovery may lead to creation of new pages so we update the database_page_count
		mte->database_page_count = (get_total_size_for_block_file(&(mte->database_block_file)) - get_block_size_for_block_file(&(mte->database_block_file))) / mte->stats.page_size;

		// remove the mini transaction engine from recovery mode
		pthread_mutex_lock(&(mte->recovery_mode_lock));
		mte->is_in_recovery_mode = 0;
		pthread_mutex_unlock(&(mte->recovery_mode_lock));
	}

	// dirty page table entries may not be created upfront

	// start checkpointer thread
	mte->periodic_checkpointer_job = new_periodic_job(checkpointer, mte, checkpointing_period_in_microseconds);
	if(mte->periodic_checkpointer_job == NULL)
	{
		printf("ISSUE :: could not start checkpointer job\n");
		exit(-1);
	}

	resume_periodic_job(mte->periodic_checkpointer_job);
}

uint256 append_user_info_log_record_for_mini_transaction_engine(mini_transaction_engine* mte, int flush_after_append, const void* info, uint32_t info_size)
{
	// construct user log record
	log_record lr = {
		.type = USER_INFO,
		.uilr = {
			.info = info,
			.info_size = info_size,
		}
	};

	// serialize it, and compress it, compression can be costly so it is done without any locks held
	uint32_t serialized_lr_size = 0;
	const void* serialized_lr = serialize_and_compress_log_record(&(mte->stats), &(mte->zstrms), &lr, &serialized_lr_size);
	if(serialized_lr == NULL)
		return INVALID_LOG_SEQUENCE_NUMBER;

	// going futher we need global_lock and manager_lock (in shared mode)
	pthread_mutex_lock(&(mte->global_lock));
	shared_lock(&(mte->manager_lock), READ_PREFERRING, BLOCKING);

		wale* wale_p = &(((wal_accessor*)get_back_of_arraylist(&(mte->wa_list)))->wale_handle);

		int wal_error = 0;
		uint256 log_record_LSN = append_log_record(wale_p, serialized_lr, serialized_lr_size, 0, &wal_error); //this can never be a checkpoint

		// if log_record_LSN != INVALID and flush_after_append is set then return
		if(!are_equal_uint256(log_record_LSN, INVALID_LOG_SEQUENCE_NUMBER) && flush_after_append)
			flush_wal_logs_and_wake_up_bufferpool_waiters_UNSAFE(mte); // user info log records do not get group commit advantage

	shared_unlock(&(mte->manager_lock));
	pthread_mutex_unlock(&(mte->global_lock));

	free((void*)serialized_lr);

	return log_record_LSN;
}

int get_log_record_at_LSN_for_mini_transaction_engine(mini_transaction_engine* mte, uint256 LSN, log_record* lr)
{
	int result = 0;

	pthread_mutex_lock(&(mte->global_lock));
	shared_lock(&(mte->manager_lock), READ_PREFERRING, BLOCKING);

	uint256 first_available_LSN = ((wal_accessor*)get_front_of_arraylist(&(mte->wa_list)))->wale_LSNs_from;

	if(compare_uint256(LSN, first_available_LSN) < 0) // if LSN < first_available_LSN, return 0
		result = 0;
	else // above if case ensures that we fail instead of crashing at LSN < first_available_LSN
		result = get_parsed_log_record_UNSAFE(mte, LSN, lr, 0); // we do not allow users to read unflushed log records

	shared_unlock(&(mte->manager_lock));
	pthread_mutex_unlock(&(mte->global_lock));

	return result;
}

uint256 get_next_LSN_of_LSN_for_mini_transaction_engine(mini_transaction_engine* mte, uint256 LSN)
{
	uint256 nextLSN = INVALID_LOG_SEQUENCE_NUMBER;

	pthread_mutex_lock(&(mte->global_lock));
	shared_lock(&(mte->manager_lock), READ_PREFERRING, BLOCKING);

	uint256 first_available_LSN = ((wal_accessor*)get_front_of_arraylist(&(mte->wa_list)))->wale_LSNs_from;

	if(compare_uint256(LSN, first_available_LSN) < 0) // if LSN < first_available_LSN, return first_available_LSN
		nextLSN = first_available_LSN;
	else
		nextLSN = get_next_LSN_for_LSN_UNSAFE(mte, LSN);

	shared_unlock(&(mte->manager_lock));
	pthread_mutex_unlock(&(mte->global_lock));

	return nextLSN;
}

void intermediate_wal_flush_for_mini_transaction_engine(mini_transaction_engine* mte)
{
	pthread_mutex_lock(&(mte->global_lock));
	shared_lock(&(mte->manager_lock), READ_PREFERRING, BLOCKING);

	flush_wal_logs_and_wake_up_bufferpool_waiters_UNSAFE(mte);

	shared_unlock(&(mte->manager_lock));
	pthread_mutex_unlock(&(mte->global_lock));
}

void intermediate_bufferpool_flush_for_mini_transaction_engine(mini_transaction_engine* mte)
{
	pthread_mutex_lock(&(mte->global_lock));
	shared_lock(&(mte->manager_lock), READ_PREFERRING, BLOCKING);

	trigger_flush_all_possible_dirty_pages(&(mte->bufferpool_handle));

	shared_unlock(&(mte->manager_lock));
	pthread_mutex_unlock(&(mte->global_lock));
}

int set_wal_buffer_count(mini_transaction_engine* mte, uint64_t buffer_block_count, int* error)
{
	if(buffer_block_count < MINIMUM_WALE_FRAME_COUNT)
		return 0;

	pthread_mutex_lock(&(mte->global_lock));
	shared_lock(&(mte->manager_lock), READ_PREFERRING, BLOCKING);

	int res = modify_append_only_buffer_block_count(&(((wal_accessor*)get_back_of_arraylist(&(mte->wa_list)))->wale_handle), buffer_block_count, error);

	shared_unlock(&(mte->manager_lock));
	pthread_mutex_unlock(&(mte->global_lock));

	return res;
}

int set_bufferpool_buffer_count(mini_transaction_engine* mte, uint64_t max_frame_desc_count)
{
	if(max_frame_desc_count < MINIMUM_BUFFERPOOL_FRAME_COUNT)
		return 0;

	pthread_mutex_lock(&(mte->global_lock));
	shared_lock(&(mte->manager_lock), READ_PREFERRING, BLOCKING);

	int res = modify_max_frame_desc_count(&(mte->bufferpool_handle), max_frame_desc_count);

	shared_unlock(&(mte->manager_lock));
	pthread_mutex_unlock(&(mte->global_lock));

	return res;
}

int update_checkpointer_period_for_mini_transaction_engine(mini_transaction_engine* mte, uint64_t checkpointing_period_in_microseconds)
{
	if(checkpointing_period_in_microseconds < MINIMUM_CHECKPOINTER_PERIOD)
		return 0;

	pthread_mutex_lock(&(mte->global_lock));
	shared_lock(&(mte->manager_lock), READ_PREFERRING, BLOCKING);

	// if you want checkpointer period less intervening, then you probably also want the periodic flush to less intervening
	modify_periodic_flush_job_period(&(mte->bufferpool_handle), min(checkpointing_period_in_microseconds * 0.3, MINIMUM_BUFFERPOOL_FLUSH_PERIOD));
	update_period_for_periodic_job(mte->periodic_checkpointer_job, checkpointing_period_in_microseconds);

	shared_unlock(&(mte->manager_lock));
	pthread_mutex_unlock(&(mte->global_lock));

	return 1;
}

void debug_print_wal_logs_for_mini_transaction_engine(mini_transaction_engine* mte)
{
	pthread_mutex_lock(&(mte->global_lock));
	shared_lock(&(mte->manager_lock), READ_PREFERRING, BLOCKING);

	uint256 t = ((wal_accessor*)get_front_of_arraylist(&(mte->wa_list)))->wale_LSNs_from;

	while(!are_equal_uint256(t, INVALID_LOG_SEQUENCE_NUMBER))
	{
		log_record lr;
		if(!get_parsed_log_record_UNSAFE(mte, t, &lr, 0)) // debug print only flushed log records
			break;

		printf("LSN : "); print_uint256(t); printf("\n");
		print_log_record(&lr, &(mte->stats));printf("\n");

		destroy_and_free_parsed_log_record(&lr);

		t = get_next_LSN_for_LSN_UNSAFE(mte, t);
	}

	shared_unlock(&(mte->manager_lock));
	pthread_mutex_unlock(&(mte->global_lock));
}

void deinitialize_mini_transaction_engine(mini_transaction_engine* mte)
{
	// does the shutdown of the periodic job and deletes it
	delete_periodic_job(mte->periodic_checkpointer_job);

	pthread_mutex_lock(&(mte->global_lock));

	shared_lock(&(mte->manager_lock), WRITE_PREFERRING, BLOCKING);

	mte->shutdown_called = 1;

	// come out when both are empty
	while(!(is_empty_hashmap(&(mte->writer_mini_transactions)) && is_empty_linkedlist(&(mte->reader_mini_transactions))))
		pthread_cond_wait(&(mte->conditional_to_wait_for_execution_completion), &(mte->global_lock));

	// flush wale
	flush_wal_logs_and_wake_up_bufferpool_waiters_UNSAFE(mte);

	// flush bufferpool
	blockingly_flush_all_possible_dirty_pages(&(mte->bufferpool_handle));

	close_all_in_wal_list(&(mte->wa_list));

	shared_unlock(&(mte->manager_lock));
	pthread_mutex_unlock(&(mte->global_lock));

	deinitialize_bufferpool(&(mte->bufferpool_handle));
	close_block_file(&(mte->database_block_file));

	pthread_cond_destroy(&(mte->conditional_to_wait_for_execution_completion));
	deinitialize_rwlock(&(mte->manager_lock));
	pthread_mutex_destroy(&(mte->global_lock));

	remove_all_from_linkedlist(&(mte->reader_mini_transactions), AND_DELETE_MINI_TRANSACTIONS_NOTIFIER);

	remove_all_from_hashmap(&(mte->writer_mini_transactions), AND_DELETE_MINI_TRANSACTIONS_NOTIFIER);
	deinitialize_hashmap(&(mte->writer_mini_transactions));

	remove_all_from_hashmap(&(mte->dirty_page_table), AND_DELETE_DIRTY_PAGE_TABLE_ENTRIES_NOTIFIER);
	deinitialize_hashmap(&(mte->dirty_page_table));

	pthread_mutex_destroy(&(mte->database_expansion_lock));

	pthread_mutex_destroy(&(mte->recovery_mode_lock));

	deinit_zstream_cache(&(mte->zstrms));

	flush_and_delete_page_allocation_hints(mte->page_allocation_suggester);
}