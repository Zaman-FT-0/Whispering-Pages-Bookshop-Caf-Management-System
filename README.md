# Whispering Pages - Bookshop & Café Management System

A C-based Operating Systems project that simulates a bookshop and café booking environment. The system manages individual reading reservations, group meetings, book inventory, and shared resources while demonstrating core Operating System concepts such as process creation, multithreading, synchronization, and inter-process communication.

## Project Information

| Detail | Information |
|---|---|
| Project Name | Whispering Pages – Two Book Enthusiasts |
| Language | C |
| Platform | POSIX-compatible systems |

## Project Overview

Whispering Pages is a fictional bookshop and café where visitors can reserve individual reading spaces or organize group reading sessions and book club meetings.

The application provides a menu-driven interface for managing reservations, checking book availability, maintaining inventory, and allocating shared resources. It uses multiple threads to process concurrent activities while synchronization mechanisms prevent conflicting resource allocation.

## Features

- **Individual Bookings:** Reserve a reading space with an optional book.
- **Group Bookings:** Reserve rooms, tables, chairs, and optional audio-visual equipment.
- **Reservation Management:** View existing reservations and cancel bookings using unique reservation IDs.
- **Book Inventory:** Display, add, and restock books.
- **Availability Checking:** Check book availability for a specific date and time.
- **Resource Management:** Monitor available rooms, tables, chairs, projectors, and sound systems.
- **Concurrency Demonstration:** Simulate multiple groups, staff members, and visitors performing activities simultaneously.
- **Data Persistence:** Store inventory and reservation records in text files.
- **Manager Logging:** Record system events through inter-process communication.

## Resource Configuration

The system operates with the following resource capacities:

| Resource | Quantity |
|---|---:|
| Rooms | 6 |
| Small Tables | 3 (2 seats each) |
| Large Tables | 3 (4 seats each) |
| Total Chairs | 14 |
| Projectors | 2 |
| Sound Systems | 1 |

The book inventory initially contains 20 titles, with a maximum catalog capacity of 100 books.

## Operating System Concepts Implemented

### 1. Process Creation – `fork()`
The application creates two processes using `fork()`. The child process runs the main bookshop application, while the parent process acts as the manager and generates a final activity report.

### 2. Inter-Process Communication – Pipes
A pipe transfers event information from the child process to the parent process. The manager receives booking confirmations, rejections, cancellations, catalog updates, and other system events.

### 3. Multithreading – POSIX Threads
The project uses the pthread library to handle concurrent activities.

- Booking threads process individual and group reservations.
- Staff threads add books and restock inventory.
- Visitor threads check book availability.

### 4. Mutex Locks
Three mutex locks protect shared data:

- `scheduleLock` – Protects reservation records and scheduling operations.
- `catalogLock` – Protects shared book inventory.
- `chairLock` – Ensures chairs are acquired atomically.

### 5. Semaphores
POSIX semaphores control access to limited resources, including rooms, tables, chairs, projectors, and sound systems.

The system uses `sem_wait()` to acquire resources and `sem_post()` to release them.

## Concurrency Demonstration

The application includes a built-in demonstration that creates multiple threads to simulate concurrent bookshop activities.

| Thread Category | Number of Threads | Activity |
|---|---:|---|
| Groups | 8 | Submit booking requests |
| Staff | 2 | Add and restock books |
| Visitors | 3 | Check book availability |

The demonstration shows how mutex locks and semaphores help prevent race conditions, conflicting reservations, and inconsistent shared data.

## Technologies and Libraries

- C Programming Language
- POSIX Threads (`pthread`)
- POSIX Semaphores (`semaphore.h`)
- Process Management (`fork()`, `wait()`)
- Inter-Process Communication (`pipe()`)
- File Handling
- GCC Compiler

## Project Structure

```text
Whispering-Pages/
│
├── whispering2(1).c
├── inventory.txt              # Generated inventory data
├── reservations.txt           # Generated reservation data
├── manager_log.txt            # Manager event log
└── README.md
```

The text files are created or updated by the application when the corresponding operations are performed.

## Compilation and Execution

### Requirements
- GCC compiler
- POSIX-compatible operating system
- Support for POSIX threads and named semaphores

### Compile

```bash
gcc -std=c11 -Wall -Wextra -Wpedantic -pthread "whispering_pages.c" -o whispering_pages
```

### Run

```bash
./whispering_pages
```

**Note:** The program uses POSIX-specific system calls and named semaphores. Linux is recommended for execution. macOS may require additional configuration depending on the environment.

## Limitations

- The application uses a command-line interface rather than a graphical interface.
- Meeting durations are simulated using a short delay.
- Reservations for past dates are not prevented.
- Resource capacities are fixed.
- The concurrency demonstration can modify the inventory by adding or restocking books.

## Conclusion

Whispering Pages demonstrates the practical application of Operating System concepts in a resource management environment. By combining process creation, multithreading, mutex locks, semaphores, pipes, and file handling, the project provides a simulation of how concurrent operations and shared resources can be managed safely and efficiently.
