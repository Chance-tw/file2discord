#include <stdio.h>
#include <stdint.h>
#include <unistd.h>
#include <stdlib.h>
#include <sys/stat.h>
#include <curl/curl.h>
#include <string.h>
#include <stdatomic.h>
#include <pthread.h>

struct return_message{
    size_t size;
    char *data;
};

struct file_webhook{
    uint32_t size;
    char * webhook;
};

struct file_info{
    uint64_t size;
    uint32_t message_amount;
    char *encryption_key;
    char *file_path;
    uint64_t *message_ids;
};

struct all_thread_args_upload{
    _Atomic(int8_t) *all_done;
    uint32_t *thread_piece_amount;
    struct file_info *file_index_info;
    FILE **files;
    char **file_piece;
    struct return_message **return_message;
    CURL **handle;
    curl_mime **mime_blocks;
    curl_mimepart **mime_part;
};

struct all_thread_args_download{
    struct file_info *file_index_info;
    struct file_webhook *webhook;
    struct return_message **return_message;
    CURL **handle;
    _Atomic(uint32_t)* data_size;
    _Atomic(char *)* data;
};

struct all_thread_args_remove{
    _Atomic(int8_t) *all_done;
    struct file_webhook *webhook;
    struct file_info *file_index_info;
    struct return_message **return_message;
    CURL **handle;
};

struct thread_args{
    int8_t thread_num;
    uint8_t THREAD_COUNT;
    void *all_args_void;
    pthread_mutex_t *change_mutex;
    pthread_cond_t *change_cond;
};

size_t BLOCK_SIZE=1024*1024*20;
uint8_t ID_LENGTH=19;
uint8_t KEY_SIZE=16;
_Atomic(uint8_t) all_working=1; //1: working, 2: finished, 0: failed

//so curl give a valid return, but throws away the unneeded data
size_t curl_response_throw_away(void *incoming_bytes, size_t items, size_t item_num, void *save_location){
    return items*item_num;
}

//tests to see if a link is valid
uint8_t test_webhook(char *webhook){
    CURL *handle=curl_easy_init();
    if (!handle){
        printf("failed to initialize curl\n");
        return 0;
    }

    curl_easy_setopt(handle, CURLOPT_URL, webhook);
    curl_easy_setopt(handle, CURLOPT_NOBODY, 0L);
    curl_easy_setopt(handle, CURLOPT_WRITEFUNCTION, curl_response_throw_away);

    CURLcode result=curl_easy_perform(handle);
    uint64_t return_code=0;
    curl_easy_getinfo(handle, CURLINFO_RESPONSE_CODE, &return_code);

    curl_easy_cleanup(handle);

    if (result!=CURLE_OK || return_code==404 || return_code==401){
        printf("invalid webhook\n");
        return 0;
    }

    printf("valid webhook\n");

    return 1;
}

//checks the parameter for wait=true or adds it
struct file_webhook *manage_webhook(char *webhook){
    uint32_t size=strlen(webhook);

    struct file_webhook *file_webhook=malloc(sizeof(struct file_webhook));

    for (int i=0; i<size; i++){
        if (webhook[i]=='?'){
            char *link_parameter=webhook+i+1;
            if (strcmp("wait=true", link_parameter)==0){
                file_webhook->size=size+1; //for null terminator may add sizeof(file_webhook->size) but not really needed
                file_webhook->webhook=webhook;

                if (test_webhook(webhook)){
                    return file_webhook;
                }
            }

            printf("bad webhook parameters\n");

            free(file_webhook);
            return NULL;
        }
    }

    char wait_parameter[]="?wait=true";

    file_webhook->size=size+sizeof(wait_parameter);

    char *new_webhook=malloc(file_webhook->size);
    memcpy(new_webhook, webhook, size);
    memcpy(new_webhook+size, wait_parameter, sizeof(wait_parameter));

    file_webhook->webhook=new_webhook;

    if (test_webhook(new_webhook)){
        return file_webhook;
    }

    free(file_webhook->webhook);
    free(file_webhook);
    return NULL;
}

//if passed NULL for key it generates a key
//if passed NULL for data_block returns key and does no operation, always returns a key on success
char *encrypt_block(char *data_block, uint32_t size, char *key){
    if (!key){
        FILE *urandom=fopen("/dev/urandom", "rb");
        if (!urandom){
            printf("failed to open /dev/urandom\n");

            return NULL;
        }

        uint8_t read=fread(key, sizeof(char), KEY_SIZE, urandom);
        if (read!=KEY_SIZE){
            printf("failed to read /dev/urandom\n");

            fclose(urandom);

            return NULL;
        }

        fclose(urandom);

        return key;
    }

    if (!data_block){
        return key;
    }

    for (uint32_t i=0; i<size; i++){
        data_block[i]^=key[i%KEY_SIZE];
    }

    return key;
}

//handles filling the return_message struct
size_t curl_response_save(void *incoming_bytes, size_t items, size_t item_num, void *save_location){
    size_t total_bytes=items*item_num;
    struct return_message *message=(struct return_message *)save_location;

    char *try_realloc=realloc(message->data, message->size+total_bytes);
    if (!try_realloc){
        return 0;
    }

    message->data=try_realloc;

    memcpy(&(message->data[message->size]), incoming_bytes, total_bytes);

    message->size+=total_bytes;

    return total_bytes;
}

//appends a file_info struct ot the index file passed to it
uint8_t write_index_file(struct file_info *messages, FILE *writing_index){
    uint8_t wrote=fwrite(&messages->size, sizeof(messages->size), 1, writing_index);
    if (!wrote){
        printf("failed to write to index\n");

        return 0;
    }

    wrote=fwrite(&messages->message_amount, sizeof(messages->message_amount), 1, writing_index);
    if (!wrote){
        printf("failed to write to index\n");

        return 0;
    }

    wrote=fwrite(messages->encryption_key, KEY_SIZE, 1, writing_index);
    if (!wrote){
        printf("failed to write to index\n");

        return 0;
    }

    wrote=fwrite(messages->file_path, strlen(messages->file_path)+1, 1, writing_index);
    if (!wrote){
        printf("failed to write to index\n");

        return 0; 
    }

    wrote=fwrite(messages->message_ids, sizeof(*messages->message_ids)*messages->message_amount, 1, writing_index);
    if (!wrote){
        printf("failed to write to index\n");

        return 0; 
    }

    return 1;
}

//read in a file_info struct if passed file_name, else prints out uploaded files
//reads from index_file starting past the webhook
struct file_info *read_index_file(FILE *index_file, char *file_name){ 
    uint32_t read=0;
    uint64_t start_position=ftell(index_file);

    /*
    could do this but i feel its not needed

    if (ftell(index_file)==0){
        uint64_t size=0;
        uint8_t read=fread(&size, sizeof(size), 1, read_index);
        if (!read){
            fclose(index_file);
            return -1;
        }

        fseek(index_file, size, SEEK_CUR);
    }
    */

    struct file_info *file=malloc(sizeof(struct file_info));
    file->size=0;
    file->message_amount=0;
    file->encryption_key=calloc(KEY_SIZE, sizeof(char));
    file->file_path=malloc(1);
    if (!file->file_path){
        printf("failed to malloc\n");
        return NULL;
    }
    file->message_ids=NULL;

    //add a key size to header
    uint8_t header=sizeof(file->size)+sizeof(file->message_amount)+KEY_SIZE;

    uint64_t file_path_size=0;
    while (1){
        read=fread(&file->size, 1, sizeof(file->size), index_file);
        if (read!=sizeof(file->size)){
            if (read!=0){
                printf("index file may be corrupt\n");
            }

            free(file->file_path);
            free(file);
            
            return NULL;
        }

        read=fread(&file->message_amount, 1, sizeof(file->message_amount), index_file);
        if (read!=sizeof(file->message_amount)){
            printf("index file may be corrupt\n");

            free(file->file_path);
            free(file);
            
            return NULL;
        }

        //read in size 16 bytes
        read=fread(file->encryption_key, 1, KEY_SIZE, index_file);
        if (read!=KEY_SIZE){
            printf("index file may be corrupt\n");

            free(file->file_path);
            free(file);
            
            return NULL;
        }

        if (file->size<header+file->message_amount*sizeof(*file->message_ids)){
            printf("index file may be corrupt\n");

            free(file->file_path);
            free(file);
            
            return NULL;
        }

        file_path_size=file->size-header-file->message_amount*sizeof(*file->message_ids);
        if (file_path_size<=0){
            printf("index file may be corrupt\n");

            free(file->file_path);
            free(file);
            
            return NULL;
        }

        file->file_path=realloc(file->file_path, file_path_size); //filename cant be too big maybe
        if (!file->file_path){
            printf("failed to realloc\n");

            free(file->file_path);
            free(file);
            
            return NULL;
        }

        read=fread(file->file_path, file_path_size, 1, index_file);
        if (!read){
            printf("index file may be corrupt\n");

            free(file->file_path);
            free(file);
            
            return NULL;
        }

        if (file->file_path[file_path_size-1]!='\0'){
            printf("index file may be corrupt\n");

            free(file->file_path);
            free(file);
            
            return NULL;
        }

        if (!file_name){
            printf("file: %s\n", file->file_path);

            fseek(index_file, file->size-header-file_path_size, SEEK_CUR);

            continue;
        }

        if (strcmp(file_name, file->file_path)!=0){
            fseek(index_file, file->size-header-file_path_size, SEEK_CUR);

            continue;
        }

        file->message_ids=malloc(sizeof(*file->message_ids)*file->message_amount);
        if (!file->message_ids){
            printf("failed to malloc\n");

            free(file->file_path);
            free(file);
            
            return NULL;
        }
        read=fread(file->message_ids, sizeof(*file->message_ids)*file->message_amount, 1, index_file);
        if (!read){
            printf("index file may be corrupt\n");

            free(file->file_path);
            free(file->message_ids);
            free(file);
            
            return NULL;
        }

        fseek(index_file, start_position, SEEK_SET);
        return file;
    }
}

//removes the entry from the index and shifts anything below it up
int8_t remove_index_file(FILE *index_file, char *file_name){
    uint32_t read=0;
    uint16_t past_webhook=ftell(index_file);
    fseek(index_file, 0, SEEK_END);
    uint64_t file_end=ftell(index_file);
    fseek(index_file, past_webhook, SEEK_SET);

    struct file_info *file=malloc(sizeof(struct file_info));
    file->size=0;
    file->message_amount=0;
    file->encryption_key=calloc(KEY_SIZE, sizeof(char));
    file->file_path=malloc(1);
    if (!file->file_path){
        printf("failed to malloc\n");

        free(file);

        return -1;
    }

    uint8_t header=sizeof(file->size)+sizeof(file->message_amount)+KEY_SIZE;

    char *file_info_block=malloc(1);
    if (!file_info_block){
        printf("failed to malloc\n");

        free(file->file_path);
        free(file);

        return -1;
    }

    uint64_t read_position=0;
    uint64_t write_position=0;
    uint64_t truncate_position=0;
    uint64_t file_path_size=0;
    while (1){
        write_position=ftell(index_file);

        read=fread(&file->size, 1, sizeof(file->size), index_file);
        if (read!=sizeof(file->size)){
            printf("index file may be corrupt\n");

            free(file->file_path);
            free(file);
            free(file_info_block);
            
            return -1;
        }

        read=fread(&file->message_amount, 1, sizeof(file->message_amount), index_file);
        if (read!=sizeof(file->message_amount)){
            printf("index file may be corrupt\n");

            free(file->file_path);
            free(file);
            free(file_info_block);
            
            return -1;
        }

        read=fread(file->encryption_key, 1, KEY_SIZE, index_file);
        if (read!=KEY_SIZE){
            printf("index file may be corrupt\n");

            free(file->file_path);
            free(file);
            free(file_info_block);
            
            return -1;
        }

        if (file->size<header+file->message_amount*sizeof(*file->message_ids)){
            printf("index file may be corrupt\n");

            free(file->file_path);
            free(file);
            free(file_info_block);
            
            return -1;
        }

        file_path_size=file->size-header-file->message_amount*sizeof(*file->message_ids);
        if (file_path_size<=0){
            printf("index file may be corrupt\n");

            free(file->file_path);
            free(file);
            free(file_info_block);
            
            return -1;
        }

        file->file_path=realloc(file->file_path, file_path_size); //filename cant be too big maybe
        if (!file->file_path){
            printf("failed to realloc\n");

            free(file);
            free(file_info_block);

            return -1;
        }

        read=fread(file->file_path, file_path_size, 1, index_file);
        if (!read){
            printf("index file may be corrupt\n");

            free(file->file_path);
            free(file);
            free(file_info_block);
            
            return -1;
        }

        if (file->file_path[file_path_size-1]!='\0'){
            printf("index file may be corrupt\n");

            free(file->file_path);
            free(file);
            free(file_info_block);
            
            return -1;
        }

        fseek(index_file, file->size-header-file_path_size, SEEK_CUR);

        if (strcmp(file_name, file->file_path)!=0){
            continue;
        } 

        truncate_position=file_end-file->size;

        while (ftell(index_file)<file_end){
            read=fread(&file->size, 1, sizeof(file->size), index_file);
            if (read!=sizeof(file->size)){
                printf("index file may be corrupt\n");

                free(file->file_path);
                free(file);
                free(file_info_block);
                
                return -1;
            }

            read_position=ftell(index_file)-sizeof(file->size)+file->size;

            file_info_block=realloc(file_info_block, file->size);
            if (!file_info_block){
                printf("failed to realloc\n");

                free(file->file_path);
                free(file);
                
                return -1;
            }

            memcpy(file_info_block, &file->size, sizeof(file->size));

            read=fread(file_info_block+sizeof(file->size), file->size-sizeof(file->size), 1, index_file);
            if (!read){
                printf("index file may be corrupt\n");

                free(file->file_path);
                free(file);
                free(file_info_block);
                
                return -1;
            }

            fseek(index_file, write_position, SEEK_SET);

            read=fwrite(file_info_block, file->size, 1, index_file);
            if (!read){
                printf("failed to write to index\n");

                free(file->file_path);
                free(file);
                free(file_info_block);
                
                return -1;
            }

            write_position+=file->size;

            fseek(index_file, read_position, SEEK_SET);
        }

        fflush(index_file);
        int file_descriptor=fileno(index_file); 
        ftruncate(file_descriptor, truncate_position);

        printf("deletion complete\n");

        return 0;
    }
}

//thread function that deletes the messages
void *delete_messages(void *args_void){
    struct thread_args *args=args_void;
    struct all_thread_args_remove *all_args=args->all_args_void;;

    char *message_webhook=malloc(all_args->webhook->size+ID_LENGTH-1);
    if (!message_webhook){
        printf("shutdown stuff\n");
        return NULL;
    }
    memcpy(message_webhook, all_args->webhook->webhook, all_args->webhook->size); //message id 19 chars+\0
    memset(message_webhook+all_args->webhook->size-1, 'X', ID_LENGTH);
    message_webhook[all_args->webhook->size+ID_LENGTH-1]='\0';

    char message_id_str[ID_LENGTH+1];

    CURLcode result;
    uint64_t return_code=0;

    char time_check[]="0000000000\0";
    char time_check_blank[]="0000000000\0";
    uint8_t time_index=0;
    float sleep_time=0;

    uint32_t delete_num=args->thread_num;
    while(delete_num<all_args->file_index_info->message_amount){
        snprintf(message_id_str, sizeof(message_id_str), "%lu", all_args->file_index_info->message_ids[delete_num]);
        memcpy(message_webhook+all_args->webhook->size-1, message_id_str, ID_LENGTH);

        curl_easy_setopt(all_args->handle[args->thread_num], CURLOPT_URL, message_webhook);
            
        while (all_working==1){
            result=curl_easy_perform(all_args->handle[args->thread_num]);
            return_code=0;
            curl_easy_getinfo(all_args->handle[args->thread_num], CURLINFO_RESPONSE_CODE, &return_code);

            if (all_working==1 && return_code==429){
                printf("thread: %i, rate limited: retrying\n", args->thread_num); //ill remove later
                do{
                    //{"message": "You are being rate limited.", "retry_after": 0.3, "global": false}
                    time_check[time_index]=all_args->return_message[args->thread_num]->data[58+time_index];
                    time_index++;
                } while (time_check[time_index-1]!=',' && time_index<11);
                time_check[time_index]=0;
                time_index=0;

                sleep_time=strtof(time_check, NULL);
                if (sleep_time==0){
                    printf("thread: %i, failed to get accepted response code\n", args->thread_num);
                    
                    pthread_mutex_lock(args->change_mutex);
                    all_working=0;
                    pthread_cond_signal(args->change_cond);
                    pthread_mutex_unlock(args->change_mutex);

                    return NULL;
                }
                
                memcpy(time_check, time_check_blank, sizeof(time_check_blank));

                usleep(sleep_time*1000000);

                all_args->return_message[args->thread_num]->size=0;
                continue;
            }
            else if (all_working==1 && return_code==408){
                printf("thread: %i, timedout: retrying\n", args->thread_num);

                all_args->return_message[args->thread_num]->size=0;
                continue;
            }
            else if (result!=CURLE_OK || return_code!=204){
                printf("thread: %i, failed to get accepted response code\n", args->thread_num);
                
                pthread_mutex_lock(args->change_mutex);
                all_working=0;
                pthread_cond_signal(args->change_cond);
                pthread_mutex_unlock(args->change_mutex);

                return NULL;
            }

            break;
        }

        printf("deleted: %i\n", delete_num);

        delete_num+=args->THREAD_COUNT;
    }

    *all_args->all_done+=1;

    curl_easy_cleanup(all_args->handle[args->thread_num]);

    if (*all_args->all_done==args->THREAD_COUNT){
        pthread_mutex_lock(args->change_mutex);
        all_working=2;
        pthread_cond_signal(args->change_cond);
        pthread_mutex_unlock(args->change_mutex);
    }
    
    free(all_args->return_message[args->thread_num]->data);
    free(all_args->return_message[args->thread_num]);
    free(args);

    return NULL;
}

//deletes messages first, then removes entry from the index
int8_t delete(char *file_name, FILE *read_index, struct file_webhook *webhook,uint8_t THREAD_COUNT){
    struct file_info *file=read_index_file(read_index, file_name);
    if (!file){
        printf("file not found in index\n");
        return -1;
    }

    if (file->message_amount<THREAD_COUNT){
        THREAD_COUNT=file->message_amount;
    }

    memcpy(webhook->webhook+(webhook->size-11), "/messages/", 10);

    _Atomic(int8_t) all_done=0;
    struct return_message *return_message[THREAD_COUNT];
    CURL *handle[THREAD_COUNT];

    struct all_thread_args_remove *all_args=malloc(sizeof(struct all_thread_args_remove));
    if (!all_args){
        printf("failed to malloc\n");

        free(file->file_path);
        free(file->message_ids);
        free(file);

        return -1;
    }

    all_args->all_done=&all_done;
    all_args->webhook=webhook;
    all_args->file_index_info=file;
    all_args->return_message=return_message;
    all_args->handle=handle;

    pthread_mutex_t change_mutex=PTHREAD_MUTEX_INITIALIZER;
    pthread_cond_t change_cond=PTHREAD_COND_INITIALIZER;
    pthread_mutex_lock(&change_mutex);

    printf("starting message deletion\n");

    pthread_t threads[THREAD_COUNT];
    struct thread_args *args[THREAD_COUNT];
    for (int i=0; i<THREAD_COUNT; i++){
        args[i]=malloc(sizeof(struct thread_args));
        if (!args[i]){
            printf("failed to malloc\n");

            all_working=0;

            break;
        }

        args[i]->thread_num=i;
        args[i]->THREAD_COUNT=THREAD_COUNT;
        args[i]->all_args_void=all_args;
        args[i]->change_mutex=&change_mutex;
        args[i]->change_cond=&change_cond;

        return_message[i]=malloc(sizeof(struct return_message));
        if (!return_message[i]){
            printf("failed to malloc\n");

            all_working=0;

            break;
        }
        return_message[i]->data=NULL;

        handle[i]=curl_easy_init();
        if (!handle[i]){
            printf("failed to initialize curl\n");

            all_working=0;

            break;
        }

        curl_easy_setopt(handle[i], CURLOPT_CUSTOMREQUEST, "DELETE");
        curl_easy_setopt(handle[i], CURLOPT_WRITEFUNCTION, curl_response_save);
        curl_easy_setopt(handle[i], CURLOPT_WRITEDATA, return_message[i]);

        if (pthread_create(&threads[i], NULL, delete_messages, args[i])!=0){
            printf("thread: %i, failed to start\n", i);

            all_working=0;

            break;
        }

        pthread_detach(threads[i]);
    }

    if (all_working!=1){
        printf("killing before some threads may return\n");
        _exit(-1);
    }

    pthread_cond_wait(&change_cond, &change_mutex);

    if (all_working!=2){
        printf("killing before some threads may return\n");
        _exit(-1);
    }

    free(all_args);

    printf("removing index entry\n");

    return remove_index_file(read_index, file_name);
}

//reads in file pieces and uploads them
void *read_file(void *args_void){
    struct thread_args *args=args_void;
    struct all_thread_args_upload *all_args=args->all_args_void;

    //printf("thread: %i, starting\n", args->thread_num);

    size_t read=BLOCK_SIZE;

    uint32_t upload_num=1;

    uint32_t start_block=0;
    for (int i=0; i<args->thread_num; i++){
        start_block+=all_args->thread_piece_amount[i];
    }

    CURLcode result;
    uint64_t return_code=0;

    char time_check[]="0000000000\0";
    char time_check_blank[]="0000000000\0";
    uint8_t time_index=0;
    float sleep_time=0;

    uint32_t end_index=0;
    uint8_t id_found=0;

    char messge_id_str[ID_LENGTH+1];

    while (all_working==1 && read==BLOCK_SIZE){
        read=fread(all_args->file_piece[args->thread_num], 1, BLOCK_SIZE, all_args->files[args->thread_num]);
        if (read==0){
            break;
        }

        if (*(__int128_t *)all_args->file_index_info->encryption_key!=0){
            if (!encrypt_block(all_args->return_message[args->thread_num]->data, all_args->return_message[args->thread_num]->size, all_args->file_index_info->encryption_key)){
                pthread_mutex_lock(args->change_mutex);
                all_working=0;
                pthread_cond_signal(args->change_cond);
                pthread_mutex_unlock(args->change_mutex);

                return NULL;
            }
        }

        all_args->return_message[args->thread_num]->size=0;

        curl_mime_data(all_args->mime_part[args->thread_num], all_args->file_piece[args->thread_num], read);

        while (all_working==1){
            result=curl_easy_perform(all_args->handle[args->thread_num]);
            return_code=0;
            curl_easy_getinfo(all_args->handle[args->thread_num], CURLINFO_RESPONSE_CODE, &return_code);

            if (return_code==429){
                printf("thread: %i, rate limited: retrying\n", args->thread_num); //ill remove later
                do{
                    //{"message": "You are being rate limited.", "retry_after": 0.3, "global": false}
                    time_check[time_index]=all_args->return_message[args->thread_num]->data[58+time_index];
                    time_index++;
                } while (time_check[time_index-1]!=',' && time_index<11);
                time_check[time_index]=0;
                time_index=0;

                sleep_time=strtof(time_check, NULL);
                if (sleep_time==0){
                    printf("thread: %i, failed to get accepted response code\n\n", args->thread_num);
                    
                    pthread_mutex_lock(args->change_mutex);
                    all_working=0;
                    pthread_cond_signal(args->change_cond);
                    pthread_mutex_unlock(args->change_mutex);

                    return NULL;
                }
                
                memcpy(time_check, time_check_blank, sizeof(time_check_blank));

                usleep(sleep_time*1000000);

                all_args->return_message[args->thread_num]->size=0;
                continue;
            }
            else if (return_code==408){
                printf("thread: %i, timedout: retrying\n", args->thread_num);

                all_args->return_message[args->thread_num]->size=0;
                continue;
            }
            else if (result!=CURLE_OK || return_code!=200){
                printf("thread: %i, failed to get accepted response code\n", args->thread_num);
                
                pthread_mutex_lock(args->change_mutex);
                all_working=0;
                pthread_cond_signal(args->change_cond);
                pthread_mutex_unlock(args->change_mutex);

                return NULL;
            }

            //cdn links are hex components so the link will never contain "id"
            while (end_index<all_args->return_message[args->thread_num]->size){
                if (all_args->return_message[args->thread_num]->data[end_index]=='i' && all_args->return_message[args->thread_num]->data[end_index+1]=='d'){
                    if (id_found==1){
                        break;
                    }

                    id_found++;
                }
                else if (id_found>1){
                    printf("thread: %i, failed to get message id\n", args->thread_num);
                    
                    pthread_mutex_lock(args->change_mutex);
                    all_working=0;
                    pthread_cond_signal(args->change_cond);
                    pthread_mutex_unlock(args->change_mutex);

                    return NULL;
                }

                end_index++;
            }

            //+5 to get to the actual id
            memcpy(messge_id_str, all_args->return_message[args->thread_num]->data+end_index+5, ID_LENGTH);
            messge_id_str[ID_LENGTH]='\0';

            all_args->file_index_info->message_ids[start_block]=strtoull(messge_id_str, NULL, 10);
            if (all_args->file_index_info->message_ids[start_block]==0){
                printf("thread: %i, failed to get message id\n", args->thread_num);

                pthread_mutex_lock(args->change_mutex);
                all_working=0;
                pthread_cond_signal(args->change_cond);
                pthread_mutex_unlock(args->change_mutex);

                return NULL;
            }

            printf("uploaded piece: %i\n", start_block);

            upload_num++;
            start_block++;
            id_found=0;
            end_index=0;

            break;
        }

        if (upload_num>all_args->thread_piece_amount[args->thread_num]){
            break;
        }
    }

    *all_args->all_done+=1;

    fclose(all_args->files[args->thread_num]);
    free(all_args->file_piece[args->thread_num]);
    free(all_args->return_message[args->thread_num]->data);
    free(all_args->return_message[args->thread_num]);
    curl_mime_free(all_args->mime_blocks[args->thread_num]);
    curl_easy_cleanup(all_args->handle[args->thread_num]);

    if (*all_args->all_done==args->THREAD_COUNT){
        pthread_mutex_lock(args->change_mutex);
        all_working=2;
        pthread_cond_signal(args->change_cond);
        pthread_mutex_unlock(args->change_mutex);
    }
    
    free(args);

    return NULL;
}

//preps the information the threads need to upload a file and creates teh threads
struct file_info *upload(char *file_name, size_t file_size, uint8_t THREAD_COUNT, uint8_t encrypt, char *webhook_base){
    struct file_info *file_index_info=malloc(sizeof(struct file_info));
    if (!file_index_info){
        printf("failed to malloc\n");

        return NULL;
    }
    file_index_info->file_path=file_name;

    uint32_t total_blocks=(file_size+BLOCK_SIZE-1)/BLOCK_SIZE;

    if (total_blocks<THREAD_COUNT){
        THREAD_COUNT=total_blocks;
    }

    uint32_t thread_piece_amount[THREAD_COUNT];
    size_t thread_start_offset[THREAD_COUNT];

    uint32_t base_thread_amount=total_blocks/THREAD_COUNT;
    uint8_t excess=total_blocks%THREAD_COUNT;

    size_t block_offset_total=0;
    for (int i=0; i<THREAD_COUNT; i++){
        if (excess!=0){
            thread_piece_amount[i]=base_thread_amount+1;
            excess--;
        }
        else{
            thread_piece_amount[i]=base_thread_amount;
        }

        thread_start_offset[i]=block_offset_total*BLOCK_SIZE;
        block_offset_total+=thread_piece_amount[i];
    }

    file_index_info->message_amount=total_blocks;
    file_index_info->encryption_key=calloc(KEY_SIZE, sizeof(char));
    if (!file_index_info->encryption_key){
        printf("failed to malloc\n");

        return NULL;
    }

    if (encrypt){
        if (!encrypt_block(NULL, 0, file_index_info->encryption_key)){
            return NULL;
        }
    }

    file_index_info->message_ids=malloc(sizeof(*file_index_info->message_ids)*total_blocks);
    if (!file_index_info->message_ids){
        printf("failed to malloc\n");

        free(file_index_info);

        return NULL;
    }

    _Atomic(int8_t) all_done=0;
    FILE *files[THREAD_COUNT];
    char *file_pieces[THREAD_COUNT];
    struct return_message *messages[THREAD_COUNT];
    CURL *handles[THREAD_COUNT];
    curl_mimepart *part[THREAD_COUNT];
    curl_mime *mime_blocks[THREAD_COUNT];

    struct all_thread_args_upload *all_args=malloc(sizeof(struct all_thread_args_upload));
    if (!file_index_info->message_ids){
        printf("failed to malloc\n");

        free(file_index_info->message_ids);
        free(file_index_info);

        return NULL;
    }

    all_args->all_done=&all_done;
    all_args->thread_piece_amount=thread_piece_amount; 
    all_args->file_index_info=file_index_info;
    all_args->files=files;
    all_args->file_piece=file_pieces;
    all_args->return_message=messages;
    all_args->handle=handles;
    all_args->mime_blocks=mime_blocks;
    all_args->mime_part=part;

    pthread_mutex_t change_mutex=PTHREAD_MUTEX_INITIALIZER;
    pthread_cond_t change_cond=PTHREAD_COND_INITIALIZER;
    pthread_mutex_lock(&change_mutex);

    printf("starting upload\n");

    //no frees after this since on error _exit(-1) gets called
    pthread_t threads[THREAD_COUNT];
    for (int i=0; i<THREAD_COUNT; i++){
        all_args->files[i]=fopen(file_name, "rb");
        if (!all_args->files[i]){
            printf("failed to open file\n");

            all_working=0;
            
            break;
        }
        fseek(files[i], thread_start_offset[i], SEEK_SET);
        
        all_args->file_piece[i]=malloc(BLOCK_SIZE);
        if (!all_args->file_piece[i]){
            printf("failed to malloc\n");

            all_working=0;

            break;
        }

        all_args->return_message[i]=malloc(sizeof(struct return_message));
        if (!all_args->return_message[i]){
            printf("failed to malloc\n");
            all_working=0;

            break;
        }
        all_args->return_message[i]->size=0;
        all_args->return_message[i]->data=NULL;

        all_args->handle[i]=curl_easy_init();
        if (!all_args->handle[i]){
            printf("thread: %i, failed to initialize curl\n", i);

            all_working=0;

            break;
        }

        curl_easy_setopt(all_args->handle[i], CURLOPT_URL, webhook_base);

        mime_blocks[i]=curl_mime_init(all_args->handle[i]);
        all_args->mime_part[i]=curl_mime_addpart(mime_blocks[i]);
        curl_easy_setopt(all_args->handle[i], CURLOPT_MIMEPOST, mime_blocks[i]);

        curl_mime_name(all_args->mime_part[i], "files[0]");
        curl_mime_filename(all_args->mime_part[i], "file_piece");

        curl_easy_setopt(all_args->handle[i], CURLOPT_WRITEFUNCTION, curl_response_save);
        curl_easy_setopt(all_args->handle[i], CURLOPT_WRITEDATA, all_args->return_message[i]);

        struct thread_args *args=malloc(sizeof(struct thread_args));
        if (!args){
            printf("failed to malloc\n");

            all_working=0;

            break;
        }

        args->thread_num=i;
        args->THREAD_COUNT=THREAD_COUNT;
        args->all_args_void=all_args;
        args->change_mutex=&change_mutex;
        args->change_cond=&change_cond;

        if (pthread_create(&threads[i], NULL, read_file, args)!=0){
            printf("thread: %i, failed to start\n", i);
            all_working=0;

            break;
        }

        pthread_detach(threads[i]);
    }

    if (all_working==1){
       pthread_cond_wait(&change_cond, &change_mutex);
    }

    if (all_working!=2){
        printf("killing before some threads may return\n");
        _exit(-1);
    }

    free(all_args);

    file_index_info->size=sizeof(file_index_info->size)+
    sizeof(file_index_info->message_amount)+
    KEY_SIZE+
    strlen(file_index_info->file_path)+1+
    (file_index_info->message_amount*sizeof(*file_index_info->message_ids));

    return file_index_info;
}

//find the cdn from message request then downloads content to hand off to download()
void *read_messages(void *args_void){
    struct thread_args *args=args_void;
    struct all_thread_args_download *all_args=args->all_args_void;

    //printf("thread: %i, starting\n", args->thread_num);

    char *message_webhook=malloc(all_args->webhook->size+ID_LENGTH-1);
    if (!message_webhook){
        pthread_mutex_lock(args->change_mutex);
        all_working=0;
        pthread_cond_signal(args->change_cond);
        pthread_mutex_unlock(args->change_mutex);

        return NULL;
    }
    memcpy(message_webhook, all_args->webhook->webhook, all_args->webhook->size); //message id 19 chars+\0
    message_webhook[all_args->webhook->size+ID_LENGTH-1]='\0';
    char message_id_str[ID_LENGTH+1];

    uint32_t url_index=0;
    uint32_t end_index=0;

    char *cdn_link=malloc(1);
    if (!cdn_link){
        pthread_mutex_lock(args->change_mutex);
        all_working=0;
        pthread_cond_signal(args->change_cond);
        pthread_mutex_unlock(args->change_mutex);

        return NULL;
    }

    CURLcode result;
    uint64_t return_code=0;
    char time_check[]="0000000000\0";
    char time_check_blank[]="0000000000\0";
    uint8_t time_index=0;
    float sleep_time=0;

    uint32_t download_num=args->thread_num;
    while(download_num<all_args->file_index_info->message_amount){
        snprintf(message_id_str, sizeof(message_id_str), "%lu", all_args->file_index_info->message_ids[download_num]);
        memcpy(message_webhook+all_args->webhook->size-1, message_id_str, ID_LENGTH);
        
        curl_easy_setopt(all_args->handle[args->thread_num], CURLOPT_URL, message_webhook);

        while (all_working==1){
            result=curl_easy_perform(all_args->handle[args->thread_num]);
            return_code=0;
            curl_easy_getinfo(all_args->handle[args->thread_num], CURLINFO_RESPONSE_CODE, &return_code);

            if (all_working==1 && return_code==404)
                printf("404\n");

            if (all_working==1 && return_code==429){
                printf("thread: %i, rate limited: retrying\n", args->thread_num); //ill remove later
                do{
                    //{"message": "You are being rate limited.", "retry_after": 0.3, "global": false}
                    time_check[time_index]=all_args->return_message[args->thread_num]->data[58+time_index];
                    time_index++;
                } while (time_check[time_index-1]!=',' && time_index<11);
                time_check[time_index]=0;
                time_index=0;

                sleep_time=strtof(time_check, NULL);
                if (sleep_time==0){
                    printf("thread: %i, failed to get accepted response code\n", args->thread_num);
                    
                    pthread_mutex_lock(args->change_mutex);
                    all_working=0;
                    pthread_cond_signal(args->change_cond);
                    pthread_mutex_unlock(args->change_mutex);

                    return NULL;
                }
                
                memcpy(time_check, time_check_blank, sizeof(time_check_blank));

                usleep(sleep_time*1000000);

                all_args->return_message[args->thread_num]->size=0;
                continue;
            }
            else if (all_working==1 && return_code==408){
                printf("thread: %i, timedout: retrying\n", args->thread_num);

                all_args->return_message[args->thread_num]->size=0;
                continue;
            }
            else if (result!=CURLE_OK || return_code!=200){
                printf("thread: %i, failed to get accepted response code\n", args->thread_num);
                
                pthread_mutex_lock(args->change_mutex);
                all_working=0;
                pthread_cond_signal(args->change_cond);
                pthread_mutex_unlock(args->change_mutex);

                return NULL;
            }

            while (url_index<all_args->return_message[args->thread_num]->size){
                if (all_args->return_message[args->thread_num]->data[url_index]=='u' && all_args->return_message[args->thread_num]->data[url_index+1]=='r' && all_args->return_message[args->thread_num]->data[url_index+2]=='l'){
                    break;
                }

                url_index++;
            }
            //+6 to get to the actual link
            end_index=url_index+6;
            
            while (end_index<all_args->return_message[args->thread_num]->size && all_args->return_message[args->thread_num]->data[end_index]!='\"'){
                end_index++;
            }

            cdn_link=realloc(cdn_link, (end_index-1)-(url_index+6)); //remove the trailing &
            memcpy(cdn_link, all_args->return_message[args->thread_num]->data+(url_index+6), (end_index)-(url_index+6));
            cdn_link[(end_index-1)-(url_index+6)]='\0';

            break;
        }

        all_args->return_message[args->thread_num]->size=0;

        curl_easy_setopt(all_args->handle[args->thread_num], CURLOPT_URL, cdn_link);

        while (all_working==1){
            result=curl_easy_perform(all_args->handle[args->thread_num]);
            return_code=0;
            curl_easy_getinfo(all_args->handle[args->thread_num], CURLINFO_RESPONSE_CODE, &return_code);

            if (all_working==1 && return_code==429){
                printf("thread: %i, rate limited: retrying\n", args->thread_num); //ill remove later
                do{
                    //{"message": "You are being rate limited.", "retry_after": 0.3, "global": false}
                    time_check[time_index]=all_args->return_message[args->thread_num]->data[58+time_index];
                    time_index++;
                } while (time_check[time_index-1]!=',' && time_index<11);
                time_check[time_index]=0;
                time_index=0;

                sleep_time=strtof(time_check, NULL);
                if (sleep_time==0){
                    printf("thread: %i, failed to get accepted response code\n", args->thread_num);
                    
                    pthread_mutex_lock(args->change_mutex);
                    all_working=0;
                    pthread_cond_signal(args->change_cond);
                    pthread_mutex_unlock(args->change_mutex);

                    return NULL;
                }
                
                memcpy(time_check, time_check_blank, sizeof(time_check_blank));

                usleep(sleep_time*1000000);

                all_args->return_message[args->thread_num]->size=0;
                continue;
            }
            else if (all_working==1 && return_code==408){
                printf("thread: %i, timedout: retrying\n", args->thread_num);

                all_args->return_message[args->thread_num]->size=0;
                continue;
            }
            else if (result!=CURLE_OK || return_code!=200){
                printf("thread: %i, failed to get accepted response code\n", args->thread_num);
                
                pthread_mutex_lock(args->change_mutex);
                all_working=0;
                pthread_cond_signal(args->change_cond);
                pthread_mutex_unlock(args->change_mutex);

                return NULL;
            }
            
            if (*(__int128_t *)all_args->file_index_info->encryption_key!=0){
                if (!encrypt_block(all_args->return_message[args->thread_num]->data, all_args->return_message[args->thread_num]->size, all_args->file_index_info->encryption_key)){
                    pthread_mutex_lock(args->change_mutex);
                    all_working=0;
                    pthread_cond_signal(args->change_cond);
                    pthread_mutex_unlock(args->change_mutex);

                    return NULL;
                }
            }

            pthread_mutex_lock(args->change_mutex);

            all_args->data_size[download_num]=all_args->return_message[args->thread_num]->size; //-1 for null terminator
            all_args->return_message[args->thread_num]->size=0;

            all_args->data[download_num]=all_args->return_message[args->thread_num]->data;
            all_args->return_message[args->thread_num]->data=NULL;
            
            pthread_cond_signal(args->change_cond);
            pthread_mutex_unlock(args->change_mutex);

            break;
        }

        printf("downloaded num: %i\n", download_num);

        download_num+=args->THREAD_COUNT;
    }

    free(cdn_link);
    free(all_args->return_message[args->thread_num]);
    curl_easy_cleanup(all_args->handle[args->thread_num]);
    free(args);

    return 0;
}

//puts the downloaded pieces together into out_file_path
int8_t download(char *down_file_path, char *out_file_path, FILE *index_file, struct file_webhook *webhook, uint8_t THREAD_COUNT){
    struct file_info *file=read_index_file(index_file, down_file_path);
    if (!file){
        printf("file not found in index\n");

        return -1;
    }

    if (file->message_amount<THREAD_COUNT){
        THREAD_COUNT=file->message_amount;
    }

    memcpy(webhook->webhook+(webhook->size-11), "/messages/", 10);

    FILE *down_file=fopen(out_file_path, "wb");
    if (!down_file){
        printf("failed to create %s", out_file_path);

        return -1;
    }

    struct return_message *return_message[THREAD_COUNT];
    CURL *handle[THREAD_COUNT];

    struct all_thread_args_download *all_args=malloc(sizeof(struct all_thread_args_download));
    if (!all_args){
        printf("failed to malloc\n");

        return -1;
    }
    all_args->file_index_info=file;
    all_args->webhook=webhook;
    all_args->return_message=return_message;
    all_args->handle=handle;
    all_args->data_size=calloc(file->message_amount, sizeof(*all_args->data_size));
    if (!all_args->data_size){
        printf("failed to malloc\n");
        
        return -1;
    }
    all_args->data=calloc(file->message_amount, sizeof(char *));
    if (!all_args->data){
        printf("failed to malloc\n");
        
        return -1;
    }

    pthread_mutex_t change_mutex=PTHREAD_MUTEX_INITIALIZER;
    pthread_cond_t change_cond=PTHREAD_COND_INITIALIZER;

    printf("starting download\n");

    pthread_t threads[THREAD_COUNT];
    struct thread_args *args[THREAD_COUNT];
    for (int i=0; i<THREAD_COUNT; i++){
        args[i]=malloc(sizeof(struct thread_args));
        if (!args[i]){
            printf("failed to malloc\n");

            _exit(-1);
        }

        args[i]->thread_num=i;
        args[i]->THREAD_COUNT=THREAD_COUNT;
        args[i]->all_args_void=all_args;
        args[i]->change_mutex=&change_mutex;
        args[i]->change_cond=&change_cond;

        return_message[i]=malloc(sizeof(struct return_message));
        if (!return_message[i]){
            printf("failed to malloc\n");
           
            _exit(-1);
        }
        return_message[i]->size=0;
        return_message[i]->data=NULL;

        handle[i]=curl_easy_init();
        if (!handle[i]){
            printf("failed to initialize curl\n");

            _exit(-1);
        }

        curl_easy_setopt(handle[i], CURLOPT_HTTPGET, 1L);
        curl_easy_setopt(handle[i], CURLOPT_WRITEFUNCTION, curl_response_save);
        curl_easy_setopt(handle[i], CURLOPT_WRITEDATA, return_message[i]);

        if (pthread_create(&threads[i], NULL, read_messages, args[i])!=0){
            printf("thread: %i, failed to start\n", i);

            _exit(-1);
        }

        pthread_detach(threads[i]);
    }

    size_t read=0;
    for (int i=0; i<file->message_amount; i++){
        pthread_mutex_lock(&change_mutex);
        while (!all_args->data[i] && all_working==1){
           pthread_cond_wait(&change_cond, &change_mutex);
        }

        if (all_working==0){
            printf("killing before some threads may return\n");

            _exit(-1);
        }

        pthread_mutex_unlock(&change_mutex);

        read=fwrite(all_args->data[i], 1, all_args->data_size[i], down_file);
        if (read!=all_args->data_size[i]){
            printf("killing before some threads may return\n");

            _exit(-1);
        }
        
        printf("wrote num: %i to %s\n", i, out_file_path);

        free(all_args->data[i]);
    }

    fclose(down_file);
    free(all_args->data_size);
    free(all_args->data);
    free(file->file_path);
    free(file->message_ids);
    free(file);

    printf("download complete\n");

    return 0;
}

int main(int argc, char **argv){
    if (argc==1 || (argc==2 && (strcmp(argv[1], "-h")==0 || strcmp(argv[1], "--help")==0))){
        printf("Usage: file2discord [single option] [option info]\n");
        printf("\n");
        printf("Options:\n");
        printf("Note: options do not stack\n");
        printf("-h, --help                 print help screen and exit\n");
        printf("-w, --webhook [webhook]    saves the webhook to use and exits\n");
        printf("    note: can only be set once\n");
        printf("-l, --list                 list uploaded files\n");
        printf("    note: this also checks the integrity of the index\n");
        printf("-t, --threads [amount]     how many threads to use, default 2\n");
        printf("    note: 2 threads is best for a 40mb/s upload speed\n");
        printf("-e, --encrypt              encrypt files on upload, default off\n");
        printf("-u, --upload [file path]   path to the file being uploaded\n");
            //maybe make -o for uploads let you specify the index file path, but then id need index file finding logic
        printf("-d, --download [file name] name in the index of the file to be downloaded\n");
        printf("-r, --remove [file name]   name in the index of the file to be deleted\n");
        printf("-o, --output [file path]   output file path for downloads\n");
        return 0;
    }

    uint8_t up_index=0;
    uint8_t down_index=0;
    uint8_t remove_index=0;
    uint8_t out_index=0;
    uint8_t webhook_index=0;

    uint8_t list=0;
    uint8_t encrypt=0;

    uint8_t thread_amount=2;

    for (int i=1; i<argc; i++){
        if ((strcmp(argv[i], "-u")==0 || strcmp(argv[i], "--upload")==0)){
            if (down_index!=0){
                printf("Cannot do multiple operations at once\n");
                return -1;
            }

            if (remove_index!=0){
                printf("Cannot do multiple operations at once\n");
                return -1;
            }

            if (webhook_index!=0){
                printf("Cannot do multiple operations at once\n");
                return -1;
            }

            if (out_index!=0){
                printf("No output file needed for operation\n");
                return -1;
            }

            i+=1;
            if (i>=argc){
                printf("Invalid option format\n");
                return -1;
            }

            up_index=i;

            continue;
        }

        else if ((strcmp(argv[i], "-d")==0 || strcmp(argv[i], "--download")==0)){
            if (up_index!=0){
                printf("Cannot do multiple operations at once\n");
                return -1;
            }

            if (webhook_index!=0){
                printf("Cannot do multiple operations at once\n");
                return -1;
            }

            if (remove_index!=0){
                printf("Cannot do multiple operations at once\n");
                return -1;
            }

            i+=1;

            if (i>=argc){
                printf("Invalid option format\n");
                return -1;
            }

            down_index=i;

            continue;
        }

        else if ((strcmp(argv[i], "-o")==0 || strcmp(argv[i], "--output")==0)){
            if (webhook_index!=0){
                printf("Cannot do multiple operations at once\n");
                return -1;
            }

            if (remove_index!=0){
                printf("Cannot do multiple operations at once\n");
                return -1;
            }

            if (up_index!=0){
                printf("No output file needed for operation\n");
                return -1;
            }

            i+=1;

            if (i>=argc){
                printf("Invalid option format\n");
                return -1;
            }

            out_index=i;

            continue;
        }

        else if ((strcmp(argv[i], "-w")==0 || strcmp(argv[i], "--webhook")==0)){
            if (up_index!=0){
                printf("Cannot do multiple operations at once\n");
                return -1;
            }

            if (down_index!=0){
                printf("Cannot do multiple operations at once\n");
                return -1;
            }

            if (out_index!=0){
                printf("Cannot do multiple operations at once\n");
                return -1;
            }

            if (remove_index!=0){
                printf("Cannot do multiple operations at once\n");
                return -1;
            }

            i++;

            if (i>=argc){
                printf("Invalid option format\n");
                return -1;
            }

            webhook_index=i;

            continue;
        }

        if ((strcmp(argv[i], "-r")==0 || strcmp(argv[i], "--remove")==0)){
            if (down_index!=0){
                printf("Cannot do multiple operations at once\n");
                return -1;
            }

            if (up_index!=0){
                printf("Cannot do multiple operations at once\n");
                return -1;
            }

            if (webhook_index!=0){
                printf("Cannot do multiple operations at once\n");
                return -1;
            }

            if (out_index!=0){
                printf("No output file needed for operation\n");
                return -1;
            }

            i+=1;
            if (i>=argc){
                printf("Invalid option format\n");
                return -1;
            }

            remove_index=i;

            continue;
        }

        else if ((strcmp(argv[i], "-l")==0 || strcmp(argv[i], "--list")==0)){
            list=1;

            continue;
        }

        else if ((strcmp(argv[i], "-e")==0 || strcmp(argv[i], "--encrypt")==0)){
            if (down_index!=0){
                printf("Encrypt not valid for this operation\n");
                return -1;
            }

            if (remove_index!=0){
                printf("Encrypt not valid for this operation\n");
                return -1;
            }

            if (webhook_index!=0){
                printf("Encrypt not valid for this operation\n");
                return -1;
            }

            if (out_index!=0){
                printf("Encrypt not valid for this operation\n");
                return -1;
            }

            encrypt=1;

            continue;
        }

        else if ((strcmp(argv[i], "-t")==0 || strcmp(argv[i], "--threads")==0)){
            i++;

            if (i>=argc){
                printf("Invalid option format\n");
                return -1;
            }

            thread_amount=strtol(argv[i], NULL, 10);
            if (thread_amount<=0){
                printf("Invalid option format\n");
                return -1;
            }

            continue;
        }

        else{
            printf("Invalid option\n");
            return -1;
        }
    }

    char *home_dir=getenv("HOME");
    if (!home_dir){
        printf("HOME environment variable not set\n");
        return -1;
    }

    size_t len=strlen(home_dir)+sizeof("/.config/file2discord-index");
    char *index_path=malloc(len);
    snprintf(index_path, len, "%s/.config/file2discord-index", home_dir);

    CURLcode result=curl_global_init(CURL_GLOBAL_SSL);
    if(result!=CURLE_OK){
        printf("failed to initialize curl\n");

        free(index_path);

        return -1;
    }

    FILE *read_index=fopen(index_path, "rb+");
    if (!read_index){
        if (webhook_index==0){
            printf("failed to open %s, configure webhook with -w [webhook] if needed\n", index_path);
            return -1;
        }
        
        read_index=fopen(index_path, "wb");
        if (!read_index){
            if (webhook_index==0){
                printf("failed to create %s\n", index_path);
                return -1;
            }
        }
    }

    struct file_webhook *webhook=NULL;

    if (webhook_index!=0){
        if (read_index){
            printf("index file %s already exists, to change the webhook you must remove this index\n", index_path);
            printf("    note: removing %s makes uploads inaccesible\n", index_path);
            printf("          also, the same webhook used to uploads must be used for downloads");

            return 0;
        }

        webhook=manage_webhook(argv[webhook_index]);
        if (!webhook){
            fclose(read_index);
            curl_global_cleanup();
            free(index_path);

            return -1;
        }

        printf("writing to index\n");

        uint8_t wrote=fwrite(&webhook->size, sizeof(webhook->size), 1, read_index);
        if (!wrote){
            printf("failed to write to %s\n", index_path);

            fclose(read_index);
            curl_global_cleanup();
            free(index_path);

            return -1;
        }

        wrote=fwrite(webhook->webhook, webhook->size, 1, read_index);
        if (!wrote){
            printf("failed to write to %s\n", index_path);
            
            fclose(read_index);
            curl_global_cleanup();
            free(index_path);
            
            return -1;
        }

        fclose(read_index);
        curl_global_cleanup();
        free(index_path);
        return 0;
    }

    webhook=malloc(sizeof(struct file_webhook));

    uint8_t read=fread(&webhook->size, sizeof(webhook->size), 1, read_index);
    if (!read){
        printf("failed to open %s, configure webhook with -w [webhook] if needed\n", index_path);
        
        fclose(read_index);
        curl_global_cleanup();
        free(index_path);
        free(webhook);
        
        return -1;
    }

    webhook->webhook=malloc(webhook->size);

    read=fread(webhook->webhook, webhook->size, 1, read_index);
    if (!read){
        printf("failed to read %s\n", index_path);

        fclose(read_index);
        curl_global_cleanup();
        free(index_path);
        free(webhook->webhook);
        free(webhook);
        
        return -1;
    }

    if (webhook->webhook[webhook->size-1]!='\0'){
        printf("index file at may be corrupt\n");

        fclose(read_index);
        curl_global_cleanup();
        free(index_path);
        free(webhook->webhook);
        free(webhook);

        return -1;
    }

    int8_t main_return=0;

    if (up_index!=0){
        struct stat file_info;

        if (stat(argv[up_index], &file_info)!=0){
            printf("failed to fetch file stat\n");

            fclose(read_index);
            curl_global_cleanup();
            free(index_path);
            free(webhook->webhook);
            free(webhook);

            return -1;
        }

        struct file_info *check_already_uploaded=read_index_file(read_index, argv[up_index]);
        if (check_already_uploaded){
            printf("already uploaded %s\n", argv[up_index]);

            fclose(read_index);
            free(check_already_uploaded->file_path);
            free(check_already_uploaded->message_ids);
            free(check_already_uploaded);
            curl_global_cleanup();
            free(index_path);
            free(webhook->webhook);
            free(webhook);
            
            return 0;
        }

        struct file_info *messages=upload(argv[up_index], file_info.st_size, thread_amount, encrypt, webhook->webhook);
        if (!messages){
            fclose(read_index);
            curl_global_cleanup();
            free(index_path);
            free(webhook->webhook);
            free(webhook);

            return -1;
        }

        FILE *writing_index=fopen(index_path, "ab");
        if (!writing_index){
            printf("failed to open %s\n", index_path);

            fclose(read_index);
            curl_global_cleanup();
            free(index_path);
            free(webhook->webhook);
            free(webhook);

            return -1;
        }

        printf("writing to index %s", index_path);

        if (write_index_file(messages, writing_index)==0){
            fclose(writing_index);
            fclose(read_index);
            curl_global_cleanup();
            free(index_path);
            free(webhook->webhook);
            free(webhook);

            return -1;
        }

        fclose(writing_index);
        free(messages->message_ids);
        free(messages);

        printf("upload complete\n");
    }
    else if (remove_index!=0){
        main_return=delete(argv[remove_index], read_index, webhook, thread_amount);
    }
    else if (down_index!=0){
        if (out_index==0){
            out_index=down_index;
        }

        main_return=download(argv[down_index], argv[out_index],read_index, webhook, thread_amount);
    }

    //runs the list after any options, so it shows current index file after a remove or upload
    if (list){ 
        memcpy(webhook->webhook+(webhook->size-11), "?wait=true", 10); //download and deletion both change the webhook to a /messages/ webhook

        printf("webhook: %s\n", webhook->webhook);
        test_webhook(webhook->webhook);

        read_index_file(read_index, NULL);
        
        return 0;
    }

    fclose(read_index);
    free(index_path);
    free(webhook->webhook);
    free(webhook);
    curl_global_cleanup();

    return main_return;
}

/*
    gcc -g -O1 file2discord-delete-network-before-file.c -o file2discord-delete-network-before-file -lcurl -pthread -latomic

    gcc -g -O1 file2discord-delete-network-before-file.c -o file2discord-overhaul -lcurl -pthread -latomic

    sudo perf stat ./file2discord-delete-network-before-file -
*/