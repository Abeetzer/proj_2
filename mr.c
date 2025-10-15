#include "mr.h"

#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "hash.h"
#include "kvlist.h"

/*
Notes:

after you are done with writing these functions,
you have to 1st write a function that cleans up all data strctures properly
and then you have to add proper debugging so you get expected output at EVERY
step do this at map reduce function itself then you account for any edge cases
you missed before then account for pre/post conditions if missing

we will use the copy paste then free strategy here cuz its easier
*/

typedef struct {
  kvlist_t* partition;  // input list for this mapper thread
  mapper_t mapper;      // pointer to mapper function
  kvlist_t* out;        // list to store intermediate key-value pairs
} mapper_args_t;

typedef struct {
  kvlist_t* bucket;   // input list of pairs for this reducer thread
  reducer_t reducer;  // pointer to reducer function
  kvlist_t* out;      // list to store final reduced key-value pairs
} reducer_args_t;

pthread_mutex_t output_lock = PTHREAD_MUTEX_INITIALIZER;

void cleanup_mapper_out(kvlist_t** outs, size_t num_mappers) {
  for (size_t i = 0; i < num_mappers; i++) {
    kvlist_free(&outs[i]);  // frees all kvpairs and the list itself
    outs[i] = NULL;
  }
  free(outs);
}

// prototypes (static)
static kvlist_t** split_input(kvlist_t* input, size_t num_mapper) {
  // initialize output
  kvlist_t** partitions = malloc(num_mapper * sizeof(kvlist_t*));
  // find # of nodes in list
  int count = 0;
  kvlist_iterator_t* itor = kvlist_iterator_new(input);
  while (1) {
    kvpair_t* pair = kvlist_iterator_next(itor);
    if (pair == NULL) {
      break;  // kvlist_iterator_next returns NULL at the end of list
    }
    count++;
  }
  // free iterator
  kvlist_iterator_free(&itor);
  // case 1: count >= num_wrapper
  size_t base_size = count / num_mapper;  // integer division (floor)
  size_t remainder =
      count % num_mapper;  // number of partitions that get one extra node
  // make iterator to iterate thru list to add node to new list
  kvlist_iterator_t* j = kvlist_iterator_new(input);
  for (size_t i = 0; i < num_mapper;
       i++) {  // i is to track which sub list are we making
    partitions[i] = kvlist_new();
    // we should only append remainder times first then append base_size times
    //  we will either get something like 3/4,4/3, or 4/2 --> only one gives
    //  integer
    // account for all three cases here
    size_t part_size = base_size + (i < remainder ? 1 : 0);
    for (size_t k = 0; k < part_size; k++) {
      kvpair_t* pair = kvlist_iterator_next(j);
      if (pair ==
          NULL) {  // if num_nodes < num_mapper <-- keep partitions[i] empty
        break;
      } else {
        kvlist_append(partitions[i], kvpair_new(pair->key, pair->value));
      }
    }

  }  // make sure caller frees partitions later on

  kvlist_iterator_free(&j);
  return partitions;
}

void* mapper_worker(void* arg) {
  mapper_args_t* args = (mapper_args_t*)arg;
  kvlist_iterator_t* i = kvlist_iterator_new(args->partition);
  while (1) {
    kvpair_t* pair = kvlist_iterator_next(i);
    if (pair == NULL) {
      break;
    }
    args->mapper(pair, args->out);
  }
  kvlist_iterator_free(&i);
  return NULL;
}  // this function is being done in parallel by threads spawned in
   // run_mappers_threaded

static kvlist_t** run_mappers(kvlist_t** partitions, size_t num_mapper,
                              mapper_t mapper) {
  mapper_args_t args[num_mapper];
  pthread_t t[num_mapper];
  kvlist_t** out_lists = malloc(num_mapper * sizeof(kvlist_t*));

  for (size_t i = 0; i < num_mapper; i++) {
    args[i].partition = partitions[i];
    args[i].mapper = mapper;
    args[i].out = kvlist_new();
    out_lists[i] = args[i].out;
    pthread_create(&t[i], NULL, mapper_worker, &args[i]);
  }
  for (size_t i = 0; i < num_mapper; i++) {
    pthread_join(t[i], NULL);
  }
  return out_lists;
}  // returns array of intermediate lists per mapper

static kvlist_t** shuffle_to_buckets(kvlist_t** mapper_outputs,
                                     size_t num_mapper, size_t num_reducer) {
  // precond 0: num_reducer must be > 0
  if (num_reducer == 0) {
    fprintf(stderr, "Error: num_reducer must be > 0\n");
    exit(EXIT_FAILURE);
  }
  kvlist_t** buckets = malloc(num_reducer * sizeof(kvlist_t*));
  for (size_t i = 0; i < num_reducer; i++) {
    buckets[i] = kvlist_new();
  }
  // precond 1: mapper_outputs has nothing to give to shuffle
  if (mapper_outputs == NULL || num_mapper == 0) {
    return buckets;
  }

  // go through mapper_outputs
  for (size_t i = 0; i < num_mapper; i++) {
    // establish iterator
    kvlist_iterator_t* j = kvlist_iterator_new(mapper_outputs[i]);
    // for each pair in mapper_outputs[i],
    // we hash the key = bucket idx and append it to the right bucket
    while (1) {
      kvpair_t* pair = kvlist_iterator_next(j);
      if (pair == NULL) {
        break;
      }
      size_t idx = hash(pair->key) % num_reducer;
      kvlist_append(buckets[idx], kvpair_new(pair->key, pair->value));
    }
    kvlist_iterator_free(&j);
  }
  // we free the mappers_outputs array (use a cleanup function here)
  // remmeber mappers_output is an array of pointers that points to a linked
  // list
  cleanup_mapper_out(mapper_outputs, num_mapper);
  // return the array of pointers that stores linked lists of pairs grouped by
  // key
  return buckets;
}

void* reducer_worker(void* arg) {
  reducer_args_t* args = (reducer_args_t*)arg;

  // Sort the bucket by key so that same keys are contiguous
  kvlist_sort(args->bucket);

  kvlist_iterator_t* itor = kvlist_iterator_new(args->bucket);
  kvpair_t* pair = kvlist_iterator_next(itor);

  while (pair != NULL) {
    char* current_key = pair->key;

    // Temporary list to collect all values for this key
    kvlist_t* key_list = kvlist_new();

    // Collect all pairs with the same key
    do {
      kvlist_append(key_list, kvpair_new(pair->key, pair->value));
      pair = kvlist_iterator_next(itor);
    } while (pair != NULL && strcmp(pair->key, current_key) == 0);

    // Reduce this group
    args->reducer(current_key, key_list, args->out);

    kvlist_free(&key_list);
  }

  kvlist_iterator_free(&itor);
  return NULL;
}

static void concat_outputs(kvlist_t** reducer_outputs, size_t num_reducer,
                           kvlist_t* output) {
  for (size_t i = 0; i < num_reducer; i++) {
    kvlist_extend(output, reducer_outputs[i]);
  }
  // no need to free reducer_outputs since run_reducer does that for use
}

static kvlist_t* run_reducers(kvlist_t** reducer_buckets, size_t num_reducer,
                              reducer_t reducer) {
  reducer_args_t args[num_reducer];
  pthread_t t[num_reducer];
  kvlist_t** out_lists =
      malloc(num_reducer * sizeof(kvlist_t*));  // concat/free this later

  if (reducer_buckets == NULL) {
    fprintf(stderr, "Error: reducer_buckets must be NOT NULL\n");
    exit(EXIT_FAILURE);
  }

  for (size_t i = 0; i < num_reducer; i++) {
    args[i].bucket = reducer_buckets[i];
    args[i].reducer = reducer;
    args[i].out = kvlist_new();
    out_lists[i] = args[i].out;
    pthread_create(&t[i], NULL, reducer_worker, &args[i]);
  }
  for (size_t i = 0; i < num_reducer; i++) {
    pthread_join(t[i], NULL);
  }

  kvlist_t* out = kvlist_new();  // final output list
  concat_outputs(out_lists, num_reducer,
                 out);  // make array of buckets one list of pairs

  for (size_t i = 0; i < num_reducer; i++) {
    kvlist_free(&out_lists[i]);
  }

  free(out_lists);
  return out;

  // Spawn one thread per reducer bucket (or process sequentially if
  // single-threaded). Return array of output lists (or merge later into a
  // single kvlist_t* after threads join).
}

void map_reduce(mapper_t mapper, size_t num_mapper, reducer_t reducer,
                size_t num_reducer, kvlist_t* input, kvlist_t* output) {
  kvlist_t** partitions = split_input(input, num_mapper);

  kvlist_t** mappers_output = run_mappers(partitions, num_mapper, mapper);

  kvlist_t** shuffled_output =
      shuffle_to_buckets(mappers_output, num_mapper, num_reducer);

  kvlist_t* reducer_output =
      run_reducers(shuffled_output, num_reducer, reducer);

  for (size_t i = 0; i < num_mapper; i++) kvlist_free(&partitions[i]);
  for (size_t i = 0; i < num_reducer; i++) kvlist_free(&shuffled_output[i]);
  free(partitions);
  free(shuffled_output);

  kvlist_extend(output, reducer_output);

  kvlist_free(&reducer_output);
}
