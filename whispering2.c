#define _DEFAULT_SOURCE
#define _POSIX_C_SOURCE 200809L

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <unistd.h>
#include <sys/wait.h>
#include <pthread.h>
#include <semaphore.h>
#include <fcntl.h>
#include <errno.h>
#include <ctype.h>
#include <limits.h>
#include <signal.h>
#include <stdarg.h>
#include <time.h>

#define MAX_BOOKINGS    100
#define MAX_GROUPS      30
#define MAX_BOOKS       100
#define ROOM_COUNT      6
#define SMALL_TABLES    3      /* each seats 2 */
#define LARGE_TABLES    3      /* each seats 4 */
#define TOTAL_CHAIRS    14
#define PROJECTOR_COUNT 2
#define SOUND_COUNT     1
#define MEETING_MS      150    /* simulated meeting length */
#define DEMO_DATE       "2026-12-05"

#define INVENTORY_FILE   "inventory.txt"
#define RESERVATION_FILE "reservations.txt"
#define MANAGER_LOG      "manager_log.txt"

/* Kinds of resources whose usage is counted over time. */
enum {
    RES_BOOK,
    RES_SMALL_TABLE,
    RES_LARGE_TABLE,
    RES_CHAIRS,
    RES_PROJECTOR,
    RES_SOUND
};

struct Book {
    char title[60];
    char genre[40];
    int copies;
};

struct BookingRequest {
    int bookingType;       /* 1 = Individual, 2 = Group */
    char groupName[50];
    char date[15];
    char startTime[10];
    char endTime[10];
    int members;
    int preferredTable;   /* 0 = Auto, 2 = Small, 4 = Large */
    char bookTitle[60];   /* "-" if no book is required */
    int projector;        /* 1 = Yes, 0 = No */
    int sound;            /* 1 = Yes, 0 = No */
};

struct Reservation {
    int id;
    int bookingType;       /* 1 = Individual, 2 = Group */
    char groupName[50];
    char date[15];
    int start;            /* minutes after midnight */
    int end;
    int roomNumber;
    int tableType;        /* 2 = small, 4 = large */
    int chairs;
    char bookTitle[60];
    int projector;
    int sound;
};

/* ------------------------------------------------------------------ */
/* Shared data                                                         */
/* ------------------------------------------------------------------ */

struct Book inventory[MAX_BOOKS] = {
    {"Babel", "Speculative Fiction", 5},
    {"The Poppy War", "Historical Military Fantasy", 2},
    {"Kafka On The Shore", "Magical Realism", 2},
    {"Pride and Prejudice", "Romance, Coming-of-Age", 2},
    {"The Song of Achilles", "Mythological Retelling", 2},
    {"Crime and Punishment", "Literary Fiction", 2},
    {"The Cruel Prince", "High Fantasy", 2},
    {"Animal Farm", "Political Allegory", 5},
    {"1984", "Dystopian Fiction", 2},
    {"Dracula", "Gothic Fiction", 2},
    {"The Picture of Dorian Gray", "Gothic Fiction", 2},
    {"Opekkha", "Drama", 2},
    {"Deyal", "Political-Historical Fiction", 3},
    {"Nemesis", "Crime Fiction", 5},
    {"Grihodaho", "Psychological Fiction", 5},
    {"Gitanjali", "Spiritual Poetry", 3},
    {"Adarsha Hindu Hotel", "Classic Fiction", 3},
    {"Debi", "Psychological Thriller", 5},
    {"Tender is the Flesh", "Dystopian", 5},
    {"Mistborn", "Epic High Fantasy", 2}
};
int bookCount = 20;                                /* catalogLock */

struct Reservation reservations[MAX_BOOKINGS];     /* scheduleLock */
int reservationCount = 0;                          /* scheduleLock */
int nextID = 1;                                    /* scheduleLock */

pthread_mutex_t scheduleLock = PTHREAD_MUTEX_INITIALIZER;
pthread_mutex_t catalogLock  = PTHREAD_MUTEX_INITIALIZER;
pthread_mutex_t chairLock    = PTHREAD_MUTEX_INITIALIZER;

/* Resource semaphores (named POSIX semaphores work on Linux and macOS). */
sem_t *roomSem[ROOM_COUNT];
sem_t *smallTableSem  = NULL;
sem_t *largeTableSem  = NULL;
sem_t *chairSem       = NULL;
sem_t *projectorSem   = NULL;
sem_t *soundSem       = NULL;

int logFd = -1;   /* write end of the pipe to the manager process */

/* ------------------------------------------------------------------ */
/* Small utilities                                                     */
/* ------------------------------------------------------------------ */

static void sleepMs(int ms) {
    struct timespec ts;
    ts.tv_sec = ms / 1000;
    ts.tv_nsec = (long)(ms % 1000) * 1000000L;
    nanosleep(&ts, NULL);
}

static void semAcquire(sem_t *s) {
    while (sem_wait(s) == -1 && errno == EINTR) {
        /* retry if interrupted by a signal */
    }
}

static void semRelease(sem_t *s) {
    sem_post(s);
}

/* Create a semaphore and unlink its name at once; it lives until closed. */
static sem_t *createSem(const char *base, unsigned int value) {
    char name[32];
    sem_t *s;

    snprintf(name, sizeof(name), "/wp_%s_%d", base, (int)getpid());
    sem_unlink(name);
    s = sem_open(name, O_CREAT | O_EXCL, 0600, value);
    if (s != SEM_FAILED)
        sem_unlink(name);
    return s;
}

static int initSemaphores(void) {
    int i;
    char base[16];

    for (i = 0; i < ROOM_COUNT; i++) {
        snprintf(base, sizeof(base), "room%d", i + 1);
        roomSem[i] = createSem(base, 1);
        if (roomSem[i] == SEM_FAILED)
            return -1;
    }

    smallTableSem = createSem("small",  SMALL_TABLES);
    largeTableSem = createSem("large",  LARGE_TABLES);
    chairSem      = createSem("chairs", TOTAL_CHAIRS);
    projectorSem  = createSem("proj",   PROJECTOR_COUNT);
    soundSem      = createSem("sound",  SOUND_COUNT);

    if (smallTableSem == SEM_FAILED || largeTableSem == SEM_FAILED ||
        chairSem == SEM_FAILED || projectorSem == SEM_FAILED ||
        soundSem == SEM_FAILED)
        return -1;

    return 0;
}

static void closeSemaphores(void) {
    int i;

    for (i = 0; i < ROOM_COUNT; i++)
        if (roomSem[i] != NULL && roomSem[i] != SEM_FAILED)
            sem_close(roomSem[i]);

    if (smallTableSem && smallTableSem != SEM_FAILED) sem_close(smallTableSem);
    if (largeTableSem && largeTableSem != SEM_FAILED) sem_close(largeTableSem);
    if (chairSem      && chairSem      != SEM_FAILED) sem_close(chairSem);
    if (projectorSem  && projectorSem  != SEM_FAILED) sem_close(projectorSem);
    if (soundSem      && soundSem      != SEM_FAILED) sem_close(soundSem);
}

/* Send one event line to the manager process through the pipe. */
static void logEvent(const char *tag, const char *fmt, ...) {
    char msg[256], line[320], stamp[16];
    time_t now = time(NULL);
    struct tm tmv;
    va_list ap;
    ssize_t w;

    if (logFd < 0)
        return;

    va_start(ap, fmt);
    vsnprintf(msg, sizeof(msg), fmt, ap);
    va_end(ap);

    localtime_r(&now, &tmv);
    strftime(stamp, sizeof(stamp), "%H:%M:%S", &tmv);
    snprintf(line, sizeof(line), "[%s] %s: %s\n", stamp, tag, msg);

    w = write(logFd, line, strlen(line));   /* < PIPE_BUF, so atomic */
    (void)w;
}

/* ------------------------------------------------------------------ */
/* Input helpers (fgets based, so bad input can never corrupt state)   */
/* ------------------------------------------------------------------ */

static void trim(char *s) {
    size_t n = strlen(s);
    size_t start = 0;

    while (n > 0 && isspace((unsigned char)s[n - 1]))
        s[--n] = '\0';
    while (s[start] && isspace((unsigned char)s[start]))
        start++;
    if (start > 0)
        memmove(s, s + start, strlen(s + start) + 1);
}

/* Returns 0 on end of input. Over-long lines are rejected, not cut short. */
static int readLine(const char *prompt, char *buf, size_t size) {
    size_t n;
    int c, extra;

    for (;;) {
        printf("%s", prompt);
        fflush(stdout);

        if (fgets(buf, (int)size, stdin) == NULL)
            return 0;

        n = strlen(buf);
        if (n > 0 && buf[n - 1] == '\n') {
            buf[n - 1] = '\0';
            return 1;
        }

        extra = 0;
        while ((c = getchar()) != '\n' && c != EOF)
            extra++;
        if (extra == 0)
            return 1;
        printf("Input too long (maximum %zu characters).\n", size - 1);
    }
}

/* Non-empty text; '|' is replaced because it is the file separator. */
static int readText(const char *prompt, char *buf, size_t size) {
    char *p;

    for (;;) {
        if (!readLine(prompt, buf, size))
            return 0;
        trim(buf);
        for (p = buf; *p; p++)
            if (*p == '|')
                *p = '/';
        if (buf[0] != '\0')
            return 1;
        printf("Input cannot be empty.\n");
    }
}

static int readIntRange(const char *prompt, int lo, int hi, int *out) {
    char buf[64], *end;
    long v;

    for (;;) {
        if (!readLine(prompt, buf, sizeof(buf)))
            return 0;
        v = strtol(buf, &end, 10);
        while (isspace((unsigned char)*end))
            end++;
        if (end != buf && *end == '\0' && v >= lo && v <= hi) {
            *out = (int)v;
            return 1;
        }
        printf("Please enter a number between %d and %d.\n", lo, hi);
    }
}

/* Convert H:MM or HH:MM into minutes after midnight, or -1 if invalid. */
static int convertTime(const char *s) {
    int hour = 0, minute, digits = 0;

    while (isdigit((unsigned char)*s) && digits < 2) {
        hour = hour * 10 + (*s++ - '0');
        digits++;
    }
    if (digits == 0 || *s++ != ':')
        return -1;
    if (!isdigit((unsigned char)s[0]) || !isdigit((unsigned char)s[1]) ||
        s[2] != '\0')
        return -1;
    minute = (s[0] - '0') * 10 + (s[1] - '0');
    if (hour > 23 || minute > 59)
        return -1;
    return hour * 60 + minute;
}

/* Strict YYYY-MM-DD check including month lengths and leap years. */
static int validDate(const char *s) {
    static const int dim[] = {31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31};
    int i, y, m, d, maxDay;

    if (strlen(s) != 10)
        return 0;
    for (i = 0; i < 10; i++) {
        if (i == 4 || i == 7) {
            if (s[i] != '-')
                return 0;
        } else if (!isdigit((unsigned char)s[i])) {
            return 0;
        }
    }

    y = atoi(s);
    m = atoi(s + 5);
    d = atoi(s + 8);

    if (y < 2000 || y > 2100 || m < 1 || m > 12)
        return 0;

    maxDay = dim[m - 1];
    if (m == 2 && ((y % 4 == 0 && y % 100 != 0) || y % 400 == 0))
        maxDay = 29;

    return d >= 1 && d <= maxDay;
}

static int readDate(const char *prompt, char *out) {
    char buf[32];

    for (;;) {
        if (!readLine(prompt, buf, sizeof(buf)))
            return 0;
        trim(buf);
        if (validDate(buf)) {
            strcpy(out, buf);        /* out holds at least 15 bytes */
            return 1;
        }
        printf("Invalid date. Use YYYY-MM-DD (a real calendar date).\n");
    }
}

static int readTimeStr(const char *prompt, char *out) {
    char buf[32];

    for (;;) {
        if (!readLine(prompt, buf, sizeof(buf)))
            return 0;
        trim(buf);
        int t = convertTime(buf);
        if (t >= 0) {                /* store as HH:MM; out holds 10 bytes */
            snprintf(out, 10, "%02d:%02d", (t / 60) % 24, t % 60);
            return 1;
        }
        printf("Invalid time. Use HH:MM (24-hour).\n");
    }
}

/* Ask for a start and end time; end must be after start. */
static int readTimeWindow(char *startStr, char *endStr) {
    for (;;) {
        if (!readTimeStr("Start time (HH:MM, 24-hour): ", startStr))
            return 0;
        if (!readTimeStr("End time (HH:MM, 24-hour): ", endStr))
            return 0;
        if (convertTime(endStr) > convertTime(startStr))
            return 1;
        printf("End time must be after the start time.\n");
    }
}

/* ------------------------------------------------------------------ */
/* Catalog (protected by catalogLock)                                  */
/* ------------------------------------------------------------------ */

/* Caller must hold catalogLock. */
static int findBookLocked(const char *title) {
    int i;

    for (i = 0; i < bookCount; i++)
        if (strcasecmp(inventory[i].title, title) == 0)
            return i;
    return -1;
}

/* Total copies of a title, or -1 if it is not in the catalog. */
static int getCopies(const char *title) {
    int idx, copies;

    pthread_mutex_lock(&catalogLock);
    idx = findBookLocked(title);
    copies = (idx == -1) ? -1 : inventory[idx].copies;
    pthread_mutex_unlock(&catalogLock);

    return copies;
}

/* Replace a typed title with the catalog's spelling of it. */
static void useCatalogSpelling(char *title) {
    int idx;

    pthread_mutex_lock(&catalogLock);
    idx = findBookLocked(title);
    if (idx != -1)
        strcpy(title, inventory[idx].title);
    pthread_mutex_unlock(&catalogLock);
}

/* Caller must hold catalogLock. */
static void saveInventoryLocked(void) {
    FILE *file = fopen(INVENTORY_FILE, "w");
    int i;

    if (file == NULL) {
        printf("Unable to save inventory!\n");
        return;
    }

    for (i = 0; i < bookCount; i++)
        fprintf(file, "%s|%s|%d\n", inventory[i].title,
                inventory[i].genre, inventory[i].copies);

    fclose(file);
}

/* Keep a copy of a data file that has bad lines, before it gets rewritten. */
static void backupFile(const char *path) {
    char bak[64];
    FILE *in, *out;
    int c;

    snprintf(bak, sizeof(bak), "%s.bak", path);
    in = fopen(path, "r");
    if (in == NULL)
        return;
    out = fopen(bak, "w");
    if (out != NULL) {
        while ((c = fgetc(in)) != EOF)
            fputc(c, out);
        fclose(out);
        printf("Warning: bad lines in %s were skipped (original saved as %s).\n",
               path, bak);
    }
    fclose(in);
}

/* Read one line; *tooLong is set (and the rest discarded) if it did not fit. */
static int readFileLine(FILE *file, char *line, size_t size, int *tooLong) {
    int c;

    if (fgets(line, (int)size, file) == NULL)
        return 0;
    *tooLong = 0;
    if (strchr(line, '\n') == NULL)
        while ((c = fgetc(file)) != '\n' && c != EOF)
            *tooLong = 1;
    line[strcspn(line, "\r\n")] = '\0';
    return 1;
}

/* Called once at start-up, before any thread exists. */
static void loadInventory(void) {
    FILE *file = fopen(INVENTORY_FILE, "r");
    static struct Book loaded[MAX_BOOKS];
    char line[256];
    int count = 0, bad = 0, tooLong, i;

    if (file == NULL)
        return;

    while (readFileLine(file, line, sizeof(line), &tooLong)) {
        struct Book b;
        int used = 0;

        if (line[0] == '\0')
            continue;
        if (tooLong || count >= MAX_BOOKS ||
            sscanf(line, " %59[^|]|%39[^|]|%d%n",
                   b.title, b.genre, &b.copies, &used) != 3 ||
            line[used] != '\0' || b.copies < 1) {
            bad = 1;
            continue;
        }
        for (i = 0; i < count; i++)
            if (strcasecmp(loaded[i].title, b.title) == 0)
                break;
        if (i < count)
            bad = 1;                          /* duplicate title */
        else
            loaded[count++] = b;
    }

    fclose(file);

    if (bad)
        backupFile(INVENTORY_FILE);
    if (count > 0) {
        memcpy(inventory, loaded, sizeof(loaded[0]) * (size_t)count);
        bookCount = count;
    }
}

static void displayBooks(void) {
    int i;

    pthread_mutex_lock(&catalogLock);

    printf("\n========== BOOK INVENTORY ==========\n");
    for (i = 0; i < bookCount; i++) {
        printf("\nTitle: %s\n", inventory[i].title);
        printf("Genre: %s\n", inventory[i].genre);
        printf("Copies: %d\n", inventory[i].copies);
    }

    pthread_mutex_unlock(&catalogLock);
}

/* Returns 1 = added, 0 = already exists, -1 = catalog full. */
static int addBookToCatalog(const char *title, const char *genre, int copies) {
    int result;

    pthread_mutex_lock(&catalogLock);

    if (findBookLocked(title) != -1) {
        result = 0;
    } else if (bookCount >= MAX_BOOKS) {
        result = -1;
    } else {
        strncpy(inventory[bookCount].title, title,
                sizeof(inventory[bookCount].title) - 1);
        inventory[bookCount].title[sizeof(inventory[bookCount].title) - 1] = '\0';
        strncpy(inventory[bookCount].genre, genre,
                sizeof(inventory[bookCount].genre) - 1);
        inventory[bookCount].genre[sizeof(inventory[bookCount].genre) - 1] = '\0';
        inventory[bookCount].copies = copies;
        bookCount++;
        saveInventoryLocked();
        result = 1;
    }

    pthread_mutex_unlock(&catalogLock);
    return result;
}

/* Returns the new copy count, or -1 if the title does not exist. */
static int restockBook(const char *title, int extra) {
    int idx, result;

    pthread_mutex_lock(&catalogLock);

    idx = findBookLocked(title);
    if (idx == -1) {
        result = -1;
    } else {
        inventory[idx].copies += extra;
        result = inventory[idx].copies;
        saveInventoryLocked();
    }

    pthread_mutex_unlock(&catalogLock);
    return result;
}

/* ------------------------------------------------------------------ */
/* Schedule (protected by scheduleLock)                                */
/* ------------------------------------------------------------------ */

static int isOverlapping(int s1, int e1, int s2, int e2) {
    return s1 < e2 && s2 < e1;
}

/* How much of a resource one reservation uses. */
static int usageOf(const struct Reservation *r, int kind, const char *title) {
    switch (kind) {
    case RES_BOOK:        return strcasecmp(r->bookTitle, title) == 0 ? 1 : 0;
    case RES_SMALL_TABLE: return r->tableType == 2 ? 1 : 0;
    case RES_LARGE_TABLE: return r->tableType == 4 ? 1 : 0;
    case RES_CHAIRS:      return r->chairs;
    case RES_PROJECTOR:   return r->projector ? 1 : 0;
    case RES_SOUND:       return r->sound ? 1 : 0;
    }
    return 0;
}

/*
 * Peak simultaneous usage of a resource during [start, end) on a date.
 * Usage only changes when a reservation starts, so it is enough to measure
 * at 'start' and at every reservation start inside the window.
 * Caller must hold scheduleLock.
 */
static int peakUsage(const char *date, int start, int end,
                     int kind, const char *title) {
    int peak = 0, i, j;

    for (j = -1; j < reservationCount; j++) {
        int p, total = 0;

        if (j == -1) {
            p = start;
        } else {
            if (strcmp(reservations[j].date, date) != 0)
                continue;
            p = reservations[j].start;
            if (p <= start || p >= end)
                continue;
        }

        for (i = 0; i < reservationCount; i++) {
            if (strcmp(reservations[i].date, date) == 0 &&
                reservations[i].start <= p && p < reservations[i].end)
                total += usageOf(&reservations[i], kind, title);
        }

        if (total > peak)
            peak = total;
    }

    return peak;
}

/* A room is a single slot: no overlap allowed at all. */
static int isRoomAvailable(int roomNumber, const char *date,
                           int start, int end) {
    int i;

    for (i = 0; i < reservationCount; i++) {
        if (reservations[i].roomNumber == roomNumber &&
            strcmp(reservations[i].date, date) == 0 &&
            isOverlapping(start, end, reservations[i].start,
                          reservations[i].end))
            return 0;
    }
    return 1;
}

static int findFreeRoom(const char *date, int start, int end) {
    int room;

    for (room = 1; room <= ROOM_COUNT; room++)
        if (isRoomAvailable(room, date, start, end))
            return room;
    return 0;
}

/* Returns 2 (small), 4 (large) or 0 if no suitable table is free. */
static int chooseTable(int members, int preference, const char *date,
                       int start, int end) {
    int candidates[2], count = 0, i;

    if (preference == 2) {
        candidates[count++] = 2;
    } else if (preference == 4) {
        candidates[count++] = 4;
    } else {
        if (members <= 2)
            candidates[count++] = 2;
        candidates[count++] = 4;
    }

    for (i = 0; i < count; i++) {
        int t = candidates[i];

        if (members > t)
            continue;

        if (t == 2 && peakUsage(date, start, end, RES_SMALL_TABLE, NULL)
                      < SMALL_TABLES)
            return 2;
        if (t == 4 && peakUsage(date, start, end, RES_LARGE_TABLE, NULL)
                      < LARGE_TABLES)
            return 4;
    }

    return 0;
}

/* Caller must hold scheduleLock. */
static void saveReservationsLocked(void) {
    FILE *file = fopen(RESERVATION_FILE, "w");
    int i;

    if (file == NULL) {
        printf("Unable to save reservations!\n");
        return;
    }

    fprintf(file, "#nextID %d\n", nextID);   /* so IDs are never reused */

    for (i = 0; i < reservationCount; i++) {
        fprintf(file, "%d|%d|%s|%s|%d|%d|%d|%d|%d|%s|%d|%d\n",
                reservations[i].id, reservations[i].bookingType, reservations[i].groupName,
                reservations[i].date, reservations[i].start,
                reservations[i].end, reservations[i].roomNumber,
                reservations[i].tableType, reservations[i].chairs,
                reservations[i].bookTitle, reservations[i].projector,
                reservations[i].sound);
    }

    fclose(file);
}

/* Called once at start-up, before any thread exists. */
static void loadReservations(void) {
    FILE *file = fopen(RESERVATION_FILE, "r");
    char line[512];
    int bad = 0, tooLong;

    if (file == NULL)
        return;

    while (readFileLine(file, line, sizeof(line), &tooLong)) {
        struct Reservation r;
        int used = 0, saved;

        if (line[0] == '\0')
            continue;
        if (sscanf(line, "#nextID %d", &saved) == 1) {
            if (saved > nextID)
                nextID = saved;
            continue;
        }

        if (tooLong || reservationCount >= MAX_BOOKINGS ||
            sscanf(line, " %d|%d|%49[^|]|%14[^|]|%d|%d|%d|%d|%d|%59[^|]|%d|%d%n",
                   &r.id, &r.bookingType, r.groupName, r.date, &r.start, &r.end,
                   &r.roomNumber, &r.tableType, &r.chairs,
                   r.bookTitle, &r.projector, &r.sound, &used) != 12 ||
            line[used] != '\0' ||
            r.id < 1 || r.id == INT_MAX || !validDate(r.date) ||
            r.start < 0 || r.end >= 24 * 60 || r.start >= r.end ||
            r.roomNumber < 1 || r.roomNumber > ROOM_COUNT ||
            (r.bookingType != 1 && r.bookingType != 2) ||
            (r.bookingType == 1 ? r.tableType != 0
                                : (r.tableType != 2 && r.tableType != 4)) ||
            r.chairs < 1 || r.chairs > 4 ||
            (r.projector != 0 && r.projector != 1) ||
            (r.sound != 0 && r.sound != 1)) {
            bad = 1;                          /* skip corrupt records */
            continue;
        }

        reservations[reservationCount++] = r;
        if (r.id >= nextID)
            nextID = r.id + 1;
    }

    fclose(file);

    if (bad)
        backupFile(RESERVATION_FILE);
}

/* Total copies minus peak reserved copies; -1 if the book does not exist. */
static int availableCopies(const char *title, const char *date,
                           int start, int end) {
    int copies, booked, result;

    pthread_mutex_lock(&scheduleLock);       /* order: schedule -> catalog */
    copies = getCopies(title);
    if (copies < 0) {
        result = -1;
    } else {
        booked = peakUsage(date, start, end, RES_BOOK, title);
        result = copies - booked;
    }
    pthread_mutex_unlock(&scheduleLock);

    return result;
}

/* ------------------------------------------------------------------ */
/* Booking threads                                                     */
/* ------------------------------------------------------------------ */

/*
 * Try to create a reservation. Caller must hold scheduleLock.
 * Returns 1 on success, otherwise 0 with *reason set.
 */
static int tryBook(const struct BookingRequest *q, struct Reservation *out,
                   const char **reason) {
    int start = convertTime(q->startTime);
    int end = convertTime(q->endTime);
    int table, room;

    if (start < 0 || end < 0 || start >= end || !validDate(q->date) ||
        q->members < 1 || q->members > (q->bookingType == 1 ? 1 : 4) ||
        (q->bookingType != 1 && q->bookingType != 2) ||
        (q->bookingType == 1 && (q->preferredTable != 0 || q->projector || q->sound)) ||
        (q->bookingType == 2 && q->preferredTable != 0 && q->preferredTable != 2 && q->preferredTable != 4) ||
        (q->bookingType == 2 && q->preferredTable == 2 && q->members > 2) ||
        (q->projector != 0 && q->projector != 1) ||
        (q->sound != 0 && q->sound != 1)) {
        *reason = "Invalid booking information";
        return 0;
    }

    if (reservationCount >= MAX_BOOKINGS) {
        *reason = "Reservation limit reached";
        return 0;
    }

    if (strcmp(q->bookTitle, "-") != 0) {
        int copies = getCopies(q->bookTitle);

        if (copies < 0) {
            *reason = "Book not found in the catalog";
            return 0;
        }
        if (peakUsage(q->date, start, end, RES_BOOK, q->bookTitle) >= copies) {
            *reason = "All copies of that book are reserved for this time";
            return 0;
        }
    }

    if (q->projector &&
        peakUsage(q->date, start, end, RES_PROJECTOR, NULL) >= PROJECTOR_COUNT) {
        *reason = "No projector available for this time";
        return 0;
    }

    if (q->sound &&
        peakUsage(q->date, start, end, RES_SOUND, NULL) >= SOUND_COUNT) {
        *reason = "Sound system already booked for this time";
        return 0;
    }

    table = (q->bookingType == 1) ? 0 :
            chooseTable(q->members, q->preferredTable, q->date, start, end);
    if (q->bookingType == 2 && table == 0) {
        *reason = "No suitable table available for this time";
        return 0;
    }

    if (peakUsage(q->date, start, end, RES_CHAIRS, NULL) + q->members
        > TOTAL_CHAIRS) {
        *reason = "Not enough chairs available for this time";
        return 0;
    }

    room = findFreeRoom(q->date, start, end);
    if (room == 0) {
        *reason = "No room available for this time";
        return 0;
    }

    out->id = nextID++;
    out->bookingType = q->bookingType;
    strcpy(out->groupName, q->groupName);
    strcpy(out->date, q->date);
    out->start = start;
    out->end = end;
    out->roomNumber = room;
    out->tableType = table;
    out->chairs = q->members;
    strcpy(out->bookTitle, q->bookTitle);
    useCatalogSpelling(out->bookTitle);
    out->projector = q->projector;
    out->sound = q->sound;

    reservations[reservationCount++] = *out;
    saveReservationsLocked();
    return 1;
}

/*
 * Simulate the meeting itself. The group must hold its room, table,
 * equipment and chairs (semaphores) for the whole meeting.
 * Global acquisition order: room, table, projector, sound, chairs.
 */
static void holdMeeting(const struct Reservation *r) {
    sem_t *tableSem = (r->tableType == 2) ? smallTableSem : largeTableSem;
    int i;

    semAcquire(roomSem[r->roomNumber - 1]);
    if (r->tableType != 0)
        semAcquire(tableSem);
    if (r->projector)
        semAcquire(projectorSem);
    if (r->sound)
        semAcquire(soundSem);

    pthread_mutex_lock(&chairLock);          /* take all chairs atomically */
    for (i = 0; i < r->chairs; i++)
        semAcquire(chairSem);
    pthread_mutex_unlock(&chairLock);

    printf("  [Meeting] '%s' has started in Room %d (%s, %d chair%s).\n",
           r->groupName, r->roomNumber,
           r->bookingType == 1 ? "individual seat" : (r->tableType == 2 ? "small table" : "large table"),
           r->chairs, r->chairs == 1 ? "" : "s");

    sleepMs(MEETING_MS);

    printf("  [Meeting] '%s' has finished; resources released.\n",
           r->groupName);

    for (i = 0; i < r->chairs; i++)
        semRelease(chairSem);
    if (r->sound)
        semRelease(soundSem);
    if (r->projector)
        semRelease(projectorSem);
    if (r->tableType != 0)
        semRelease(tableSem);
    semRelease(roomSem[r->roomNumber - 1]);
}

/* One thread per book club / reading group. */
static void *processBooking(void *arg) {
    const struct BookingRequest *q = (const struct BookingRequest *)arg;
    struct Reservation res;
    const char *reason = "";
    int ok;

    pthread_mutex_lock(&scheduleLock);

    ok = tryBook(q, &res, &reason);

    flockfile(stdout);       /* keep other threads' output out of this block */
    printf("\n====================================\n");
    printf("Processing: %s\n", q->groupName);

    if (ok) {
        printf("BOOKING CONFIRMED!\n");
        printf("Reservation ID: %d\n", res.id);
        printf("Booking type: %s\n", res.bookingType == 1 ? "Individual" : "Group");
        printf("Name: %s\n", res.groupName);
        printf("Date: %s\n", res.date);
        printf("Time: %s - %s\n", q->startTime, q->endTime);
        printf("Room: %d\n", res.roomNumber);
        if (res.bookingType == 1) printf("Seat: Individual chair\n");
        else printf("Table: %s table\n", res.tableType == 2 ? "Small" : "Large");
        printf("Chairs allocated: %d\n", res.chairs);
        printf("Book: %s\n", res.bookTitle);
        if (res.bookingType == 2) {
            printf("Projector: %s\n", res.projector ? "Yes" : "No");
            printf("Sound system: %s\n", res.sound ? "Yes" : "No");
        }
        logEvent("BOOKED", "id=%d type=%s name='%s' room=%d %s %s-%s",
                 res.id, res.bookingType == 1 ? "individual" : "group", res.groupName, res.roomNumber, res.date,
                 q->startTime, q->endTime);
    } else {
        printf("BOOKING REJECTED: %s\n", reason);
        logEvent("REJECTED", "group='%s' reason='%s'", q->groupName, reason);
    }
    printf("====================================\n");
    funlockfile(stdout);

    pthread_mutex_unlock(&scheduleLock);

    if (ok)
        holdMeeting(&res);     /* outside the mutex: other groups keep booking */

    return NULL;
}

/* ------------------------------------------------------------------ */
/* Staff and visitor threads (concurrent catalog access)               */
/* ------------------------------------------------------------------ */

struct WorkerArg {
    int id;
};

static void *staffWorker(void *arg) {
    int id = ((struct WorkerArg *)arg)->id;
    static const char *titles[2] = {"Heart Bones", "The Alchemist"};
    static const char *genres[2] = {"Contemporary Romance", "Philosophical Fiction"};
    const char *title = titles[id % 2];
    int r, copies;

    r = addBookToCatalog(title, genres[id % 2], 3);
    if (r == 1) {
        printf("  [Staff %d] Added new book '%s' to the catalog.\n", id + 1, title);
        logEvent("CATALOG", "staff %d added '%s'", id + 1, title);
    } else if (r == 0) {
        printf("  [Staff %d] '%s' is already in the catalog.\n", id + 1, title);
    } else {
        printf("  [Staff %d] Catalog is full.\n", id + 1);
    }

    sleepMs(60);

    copies = restockBook(title, 1);
    if (copies > 0) {
        printf("  [Staff %d] Restocked '%s' (now %d copies).\n",
               id + 1, title, copies);
        logEvent("CATALOG", "staff %d restocked '%s' (now %d)",
                 id + 1, title, copies);
    }

    return NULL;
}

static void *visitorWorker(void *arg) {
    int id = ((struct WorkerArg *)arg)->id;
    static const char *titles[4] = {"Heart Bones", "The Alchemist",
                                    "Kafka On The Shore", "Babel"};
    int round;

    for (round = 0; round < 3; round++) {
        const char *title = titles[(id + round) % 4];
        int avail = availableCopies(title, DEMO_DATE, 10 * 60, 12 * 60);

        if (avail < 0)
            printf("  [Visitor %d] '%s' is not in the catalog (yet).\n",
                   id + 1, title);
        else
            printf("  [Visitor %d] '%s': %d copies free on %s 10:00-12:00.\n",
                   id + 1, title, avail, DEMO_DATE);

        sleepMs(40);
    }

    return NULL;
}

/* ------------------------------------------------------------------ */
/* Menu operations                                                     */
/* ------------------------------------------------------------------ */

static void printReservation(const struct Reservation *r) {
    printf("\nID: %d\n", r->id);
    printf("Booking type: %s\n", r->bookingType == 1 ? "Individual" : "Group");
    printf("Name: %s\n", r->groupName);
    printf("Date: %s\n", r->date);
    printf("Time: %02d:%02d - %02d:%02d\n", r->start / 60, r->start % 60,
           r->end / 60, r->end % 60);
    printf("Room: %d\n", r->roomNumber);
    if (r->bookingType == 1) printf("Seat: Individual chair\n");
    else printf("Table: %s\n", r->tableType == 2 ? "Small" : "Large");
    printf("Chairs: %d\n", r->chairs);
    printf("Book: %s\n", r->bookTitle);
    if (r->bookingType == 2) {
        printf("Projector: %s\n", r->projector ? "Yes" : "No");
        printf("Sound system: %s\n", r->sound ? "Yes" : "No");
    }
}

static void displayReservations(void) {
    int i;

    pthread_mutex_lock(&scheduleLock);

    printf("\n========== ALL RESERVATIONS ==========\n");
    if (reservationCount == 0)
        printf("No reservations found.\n");
    for (i = 0; i < reservationCount; i++)
        printReservation(&reservations[i]);

    pthread_mutex_unlock(&scheduleLock);
}

static void cancelReservation(void) {
    int id, found = -1, i;

    if (!readIntRange("\nEnter reservation ID to cancel: ", 1, INT_MAX, &id))
        return;

    pthread_mutex_lock(&scheduleLock);

    for (i = 0; i < reservationCount; i++) {
        if (reservations[i].id == id) {
            found = i;
            break;
        }
    }

    if (found == -1) {
        printf("Reservation not found!\n");
    } else {
        logEvent("CANCELLED", "id=%d group='%s'", id,
                 reservations[found].groupName);
        for (i = found; i < reservationCount - 1; i++)
            reservations[i] = reservations[i + 1];
        reservationCount--;
        saveReservationsLocked();
        printf("Reservation cancelled successfully!\n");
    }

    pthread_mutex_unlock(&scheduleLock);
}

static void displayAvailableRooms(void) {
    char date[15], startStr[10], endStr[10];
    int start, end, room, available = 0;
    int smallFree, largeFree, chairsFree, projFree, soundFree;

    if (!readDate("\nEnter date (YYYY-MM-DD): ", date) ||
        !readTimeWindow(startStr, endStr))
        return;

    start = convertTime(startStr);
    end = convertTime(endStr);

    pthread_mutex_lock(&scheduleLock);

    printf("\nFree rooms on %s, %s - %s:\n", date, startStr, endStr);
    for (room = 1; room <= ROOM_COUNT; room++) {
        if (isRoomAvailable(room, date, start, end)) {
            printf("  Room %d\n", room);
            available++;
        }
    }
    if (!available)
        printf("  No rooms available for this time.\n");

    smallFree  = SMALL_TABLES - peakUsage(date, start, end, RES_SMALL_TABLE, NULL);
    largeFree  = LARGE_TABLES - peakUsage(date, start, end, RES_LARGE_TABLE, NULL);
    chairsFree = TOTAL_CHAIRS - peakUsage(date, start, end, RES_CHAIRS, NULL);
    projFree   = PROJECTOR_COUNT - peakUsage(date, start, end, RES_PROJECTOR, NULL);
    soundFree  = SOUND_COUNT - peakUsage(date, start, end, RES_SOUND, NULL);

    pthread_mutex_unlock(&scheduleLock);

    printf("\nOther resources free for the whole window:\n");
    printf("  Small tables (seat 2): %d of %d\n", smallFree, SMALL_TABLES);
    printf("  Large tables (seat 4): %d of %d\n", largeFree, LARGE_TABLES);
    printf("  Chairs: %d of %d\n", chairsFree, TOTAL_CHAIRS);
    printf("  Projectors: %d of %d\n", projFree, PROJECTOR_COUNT);
    printf("  Sound system: %d of %d\n", soundFree, SOUND_COUNT);
}

static void checkBookAvailability(void) {
    char title[60], date[15], startStr[10], endStr[10];
    int total, avail;

    if (!readText("\nEnter book title: ", title, sizeof(title)))
        return;
    total = getCopies(title);
    if (total < 0)
        printf("\nBook not found in the catalog!\n");
    else {
        useCatalogSpelling(title);
        printf("\nBook found: %s\n", title);
        printf("Total copies: %d\n", total);

        if (!readDate("Check date (YYYY-MM-DD): ", date) ||
            !readTimeWindow(startStr, endStr))
            return;
        avail = availableCopies(title, date, convertTime(startStr),
                                convertTime(endStr));
        if (avail < 0)
            avail = 0;
        printf("\nCopies free on %s, %s - %s: %d of %d\n",
               date, startStr, endStr, avail, total);
        printf("Status: %s\n", avail > 0 ? "Available" : "Not available");
    }
}

static void addBookMenu(void) {
    char title[60], genre[40];
    int copies, r;

    if (!readText("\nEnter book title: ", title, sizeof(title)) ||
        !readText("Enter genre: ", genre, sizeof(genre)) ||
        !readIntRange("Enter number of copies: ", 1, 100000, &copies))
        return;

    r = addBookToCatalog(title, genre, copies);
    if (r == 1) {
        printf("\nBook added successfully!\n");
        logEvent("CATALOG", "added '%s' (%d copies)", title, copies);
    } else if (r == 0) {
        printf("Book already exists!\n");
    } else {
        printf("Inventory is full!\n");
    }
}

/* Read one complete booking request. type: 1 = individual, 2 = group. */
static int collectBooking(struct BookingRequest *r, int type) {
    int pref;

    memset(r, 0, sizeof(*r));
    r->bookingType = type;

    if (type == 1) {
        if (!readText("\nCustomer name: ", r->groupName, sizeof(r->groupName)))
            return 0;
        if (!readDate("Visit date (YYYY-MM-DD): ", r->date))
            return 0;
        if (!readTimeWindow(r->startTime, r->endTime))
            return 0;
        r->members = 1;
        r->preferredTable = 0;
        if (!readText("Book title (exact title, or -): ", r->bookTitle,
                      sizeof(r->bookTitle)))
            return 0;
        r->projector = 0;
        r->sound = 0;
    } else {
        if (!readText("\nGroup name: ", r->groupName, sizeof(r->groupName)))
            return 0;
        if (!readDate("Meeting date (YYYY-MM-DD): ", r->date))
            return 0;
        if (!readTimeWindow(r->startTime, r->endTime))
            return 0;
        if (!readIntRange("Number of members (1-4): ", 1, 4, &r->members))
            return 0;

        for (;;) {
            if (!readIntRange("Preferred table (0=Auto, 2=Small, 4=Large): ",
                              0, 4, &pref))
                return 0;
            if (pref == 1 || pref == 3) {
                printf("Please enter 0, 2 or 4.\n");
                continue;
            }
            if (pref == 2 && r->members > 2) {
                printf("A small table seats only 2. Choose 0 or 4.\n");
                continue;
            }
            r->preferredTable = pref;
            break;
        }

        if (!readText("Book title (exact title, or -): ", r->bookTitle,
                      sizeof(r->bookTitle)))
            return 0;
        if (!readIntRange("Projector needed? (1=Yes, 0=No): ", 0, 1, &r->projector))
            return 0;
        if (!readIntRange("Sound system needed? (1=Yes, 0=No): ", 0, 1, &r->sound))
            return 0;
    }
    return 1;
}

/* Menu option 1: choose individual or group booking. */
static void createBookings(void) {
    struct BookingRequest requests[MAX_GROUPS];
    pthread_t threads[MAX_GROUPS];
    int created[MAX_GROUPS] = {0};
    int type, n, i;

    printf("\n========== CREATE A BOOKING ==========\n");
    printf("1. Individual Reading\n");
    printf("2. Group Reading\n");
    printf("3. Back to Main Menu\n");
    if (!readIntRange("Choose booking type: ", 1, 3, &type) || type == 3)
        return;

    if (type == 1) {
        if (!readIntRange("\nNumber of individual bookings: ", 1, MAX_GROUPS, &n))
            return;
    } else {
        if (!readIntRange("\nNumber of group bookings: ", 1, MAX_GROUPS, &n))
            return;
    }

    for (i = 0; i < n; i++) {
        printf("\n========== %s BOOKING %d ==========\n",
               type == 1 ? "INDIVIDUAL" : "GROUP", i + 1);
        if (!collectBooking(&requests[i], type))
            return;
    }

    printf("\nCreating booking threads...\n");
    for (i = 0; i < n; i++) {
        if (pthread_create(&threads[i], NULL, processBooking, &requests[i]) != 0)
            printf("Thread creation failed for booking %d!\n", i + 1);
        else
            created[i] = 1;
    }
    for (i = 0; i < n; i++)
        if (created[i]) pthread_join(threads[i], NULL);

    printf("\nAll booking requests processed!\n");
}

/*
 * Menu option 8: automatic demo. Eight groups compete for rooms, books,
 * tables, chairs and equipment while staff threads update the catalog and
 * visitor threads query it, all at the same time.
 */
static void runDemo(void) {
    static const struct BookingRequest preset[] = {
        /* name,              date,      start,   end,     mem, tbl, book,                 proj, snd */
        {2, "Kafka Readers",     DEMO_DATE, "10:00", "12:00", 2, 0, "Kafka On The Shore", 1, 0},
        {2, "Kafka Debaters",    DEMO_DATE, "11:00", "13:00", 2, 0, "Kafka On The Shore", 1, 0},
        {2, "Kafka Night Owls",  DEMO_DATE, "11:30", "12:30", 2, 0, "Kafka On The Shore", 0, 0},
        {2, "Poppy War Club",    DEMO_DATE, "10:00", "11:00", 4, 4, "The Poppy War",      1, 0},
        {2, "Alchemy Circle",    DEMO_DATE, "10:00", "12:00", 3, 0, "-",                  0, 1},
        {2, "Sound Seekers",     DEMO_DATE, "10:30", "11:30", 3, 0, "-",                  0, 1},
        {2, "Dracula Society",   DEMO_DATE, "14:00", "16:00", 4, 4, "Dracula",            0, 0},
        {2, "Poets Corner",      DEMO_DATE, "14:00", "15:00", 2, 2, "Gitanjali",          0, 1}
    };
    enum { GROUPS = 8, STAFF = 2, VISITORS = 3 };

    struct BookingRequest requests[GROUPS];
    struct WorkerArg staffArgs[STAFF], visitorArgs[VISITORS];
    pthread_t groupT[GROUPS], staffT[STAFF], visitorT[VISITORS];
    int groupOk[GROUPS] = {0}, staffOk[STAFF] = {0}, visitorOk[VISITORS] = {0};
    int i;

    memcpy(requests, preset, sizeof(requests));

    printf("\nStarting concurrency demo: %d groups, %d staff, %d visitors "
           "running at the same time...\n", GROUPS, STAFF, VISITORS);

    for (i = 0; i < STAFF; i++) {
        staffArgs[i].id = i;
        staffOk[i] = (pthread_create(&staffT[i], NULL, staffWorker,
                                     &staffArgs[i]) == 0);
    }
    for (i = 0; i < VISITORS; i++) {
        visitorArgs[i].id = i;
        visitorOk[i] = (pthread_create(&visitorT[i], NULL, visitorWorker,
                                       &visitorArgs[i]) == 0);
    }
    for (i = 0; i < GROUPS; i++)
        groupOk[i] = (pthread_create(&groupT[i], NULL, processBooking,
                                     &requests[i]) == 0);

    for (i = 0; i < GROUPS; i++)
        if (groupOk[i]) pthread_join(groupT[i], NULL);
    for (i = 0; i < STAFF; i++)
        if (staffOk[i]) pthread_join(staffT[i], NULL);
    for (i = 0; i < VISITORS; i++)
        if (visitorOk[i]) pthread_join(visitorT[i], NULL);

    printf("\nDemo finished. Use option 2 to see the final schedule.\n");
}

/* ------------------------------------------------------------------ */
/* Bookshop process (child) and manager process (parent)               */
/* ------------------------------------------------------------------ */

static void runBookshop(void) {
    int choice;

    if (initSemaphores() != 0) {
        perror("sem_open");
        closeSemaphores();
        return;
    }

    loadInventory();
    loadReservations();
    logEvent("SYSTEM", "bookshop process started (pid %d)", (int)getpid());

    printf("\n       WHISPERING PAGES CAFE        \n");
    printf("       READING & BOOKING SYSTEM     \n");

    for (;;) {
        printf("\n             MAIN MENU           \n");
        printf("1. Create a Booking\n");
        printf("2. Display all reservations\n");
        printf("3. Display available resources (rooms/tables/chairs/equipment)\n");
        printf("4. Display book inventory\n");
        printf("5. Check book availability\n");
        printf("6. Add a new book\n");
        printf("7. Cancel reservation\n");
        printf("8. Run concurrency demo (groups + staff + visitors)\n");
        printf("9. Exit\n");

        if (!readIntRange("\nEnter choice: ", 1, 9, &choice))
            break;                                   /* end of input */

        if (choice == 1)      createBookings();
        else if (choice == 2) displayReservations();
        else if (choice == 3) displayAvailableRooms();
        else if (choice == 4) displayBooks();
        else if (choice == 5) checkBookAvailability();
        else if (choice == 6) addBookMenu();
        else if (choice == 7) cancelReservation();
        else if (choice == 8) runDemo();
        else {
            printf("\nThank you for visiting Whispering Pages!\n");
            break;
        }
    }

    logEvent("SYSTEM", "bookshop process closing");
    closeSemaphores();
}

int main(void) {
    int fds[2];
    pid_t pid;

    if (pipe(fds) == -1) {
        perror("pipe");
        return 1;
    }

    pid = fork();
    if (pid < 0) {
        printf("Process creation failed!\n");
        return 1;
    }

    if (pid == 0) {
        /* Child: the bookshop. Sends events to the manager. */
        close(fds[0]);
        logFd = fds[1];
        signal(SIGPIPE, SIG_IGN);
        runBookshop();
        close(logFd);
        return 0;
    } else {
        /* Parent: the manager. Records events, then reports. */
        FILE *in, *logFile;
        char line[512];
        int booked = 0, rejected = 0, cancelled = 0, catalog = 0, status;

        signal(SIGINT, SIG_IGN);   /* Ctrl+C stops the shop; still report */
        close(fds[1]);
        in = fdopen(fds[0], "r");
        logFile = fopen(MANAGER_LOG, "a");

        while (in != NULL && fgets(line, sizeof(line), in) != NULL) {
            if (logFile != NULL) {
                fputs(line, logFile);
                fflush(logFile);
            }
            if (strstr(line, "] BOOKED:"))         booked++;
            else if (strstr(line, "] REJECTED:"))  rejected++;
            else if (strstr(line, "] CANCELLED:")) cancelled++;
            else if (strstr(line, "] CATALOG:"))   catalog++;
        }

        if (in != NULL)
            fclose(in);
        if (logFile != NULL)
            fclose(logFile);

        waitpid(pid, &status, 0);

        printf("\n=========== MANAGER REPORT ===========\n");
        printf("Manager process (PID %d): bookshop process %d has closed.\n",
               (int)getpid(), (int)pid);
        printf("Bookings confirmed : %d\n", booked);
        printf("Bookings rejected  : %d\n", rejected);
        printf("Cancellations      : %d\n", cancelled);
        printf("Catalog updates    : %d\n", catalog);
        printf("Full event log     : %s\n", MANAGER_LOG);
        printf("Booking system closed.\n");
    }

    return 0;
}