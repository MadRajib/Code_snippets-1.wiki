# Logger Sytem

- App imports LogShared
- creates the logs submit to shared mem and singal log manager
- logmanager comsumes the data and pushes logs to any logcat like requesting apps

```cpp
// LogShared.h shared with app and the logging system
struct LogEntry {
    std::atomic<bool> ready; // Key for lock-free: reader waits for this
    uint32_t pid;
    char msg[256];
};

struct SharedBuffer {
    std::atomic<uint64_t> head; // Writers increment this to claim a slot
    std::atomic<uint64_t> tail; // logd increments this after consuming
    LogEntry slots[RING_SIZE];
};
```

```cpp
class LogServer {
    SharedBuffer* shm;
    int efd;
    int server_fd;
    std::vector<int> readers;

public:
    void init() {
        // Setup SHM
        int shm_fd = shm_open(SHM_PATH, O_CREAT | O_RDWR, 0666);
        ftruncate(shm_fd, sizeof(SharedBuffer));
        shm = (SharedBuffer*)mmap(NULL, sizeof(SharedBuffer), PROT_READ|PROT_WRITE, MAP_SHARED, shm_fd, 0);
        
        // Setup EventFD and Socket
        efd = eventfd(0, EFD_NONBLOCK);
        server_fd = socket(AF_UNIX, SOCK_STREAM, 0);
        // ... (bind and listen logic for SOCKET_PATH) ...
    }

    void run() {
        pollfd fds[2] = {{efd, POLLIN, 0}, {server_fd, POLLIN, 0}};
        while (true) {
            poll(fds, 2, -1);
            if (fds[0].revents & POLLIN) consume_shm();
            if (fds[1].revents & POLLIN) accept_reader();
        }
    }

    void consume_shm() {
        uint64_t val;
        read(efd, &val, 8); // Clear eventfd

        uint64_t t = shm->tail.load();
        while (t < shm->head.load()) {
            LogEntry& entry = shm->slots[t % RING_SIZE];
            if (!entry.ready.load()) break; // Writer isn't finished yet

            broadcast(entry);
            
            entry.ready.store(false); // Reset slot
            shm->tail.store(++t);      // Move tail
        }
    }

    void broadcast(LogEntry& e) {
        for (auto it = readers.begin(); it != readers.end();) {
            if (send(*it, &e, sizeof(LogEntry), MSG_NOSIGNAL) < 0) {
                close(*it); it = readers.erase(it); // Remove dead readers
            } else { ++it; }
        }
    }

    void accept_reader() {
        int r = accept(server_fd, NULL, NULL);
        readers.push_back(r);
    }
};
```
```cpp
class LogWriter {
    SharedBuffer* shm;
    int efd;

public:
    void log(const char* message) {
        // 1. Claim a slot atomically
        uint64_t ticket = shm->head.fetch_add(1);
        LogEntry& entry = shm->slots[ticket % RING_SIZE];

        // 2. Write data (Reader won't see this yet because ready is false)
        entry.pid = getpid();
        strncpy(entry.msg, message, 255);

        // 3. Commit: Set ready to true and signal
        entry.ready.store(true);
        uint64_t signal = 1;
        write(efd, &signal, 8);
    }
};
```

```cpp
#include <sys/socket.h>
#include <sys/un.h>
#include "LogShared.h"

int main() {
    int fd = socket(AF_UNIX, SOCK_STREAM, 0);
    sockaddr_un addr = {AF_UNIX, SOCKET_PATH};
    connect(fd, (sockaddr*)&addr, sizeof(addr));

    LogEntry entry;
    while (read(fd, &entry, sizeof(LogEntry)) > 0) {
        printf("[%d]: %s\n", entry.pid, entry.msg);
    }
    return 0;
}
```