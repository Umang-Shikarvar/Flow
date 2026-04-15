# Flow

> Generated from full codebase analysis.  
> Module: `github.com/umangshikarvar/dvfs` | Language: Go 1.24 | Transport: gRPC (optionally TLS)

---

## Table of Contents

1. [System Architecture Overview](#1-system-architecture-overview)
2. [Component & Package Map](#2-component--package-map)
3. [Startup Flows](#3-startup-flows)
   - [3a. MetaServer Startup](#3a-metaserver-startup)
   - [3b. FileServer Startup](#3b-fileserver-startup)
   - [3c. Client Startup & Root Selection](#3c-client-startup--root-selection)
4. [File System Bootstrapping](#4-file-system-bootstrapping)
5. [Core File Operations](#5-core-file-operations)
   - [5a. Create File / Directory](#5a-create-file--directory)
   - [5b. Upload File (Streaming)](#5b-upload-file-streaming)
   - [5c. Download File (Streaming)](#5c-download-file-streaming)
   - [5d. Read File (with Cache)](#5d-read-file-with-cache)
   - [5e. Delete File / Directory](#5e-delete-file--directory)
   - [5f. Change Directory (cd)](#5f-change-directory-cd)
6. [Trash Operations](#6-trash-operations)
   - [6a. Trash (Soft Delete)](#6a-trash-soft-delete)
   - [6b. Restore from Trash](#6b-restore-from-trash)
   - [6c. Clear Trash / Delete from Trash](#6c-clear-trash--delete-from-trash)
7. [Sharing Flows](#7-sharing-flows)
   - [7a. Share a Directory](#7a-share-a-directory)
   - [7b. Unshare a Directory](#7b-unshare-a-directory)
8. [Cache System](#8-cache-system)
   - [8a. CNode Tree Structure](#8a-cnode-tree-structure)
   - [8b. Cache Invalidation (Callback)](#8b-cache-invalidation-callback)
9. [Heartbeat & Stale Detection](#9-heartbeat--stale-detection)
10. [MetaServer State Machine](#10-metaserver-state-machine)
11. [ACL & Persistence Layer](#11-acl--persistence-layer)
12. [Full Request Lifecycle (Navigate + File Op)](#12-full-request-lifecycle-navigate--file-op)
13. [Data Model](#13-data-model)

---

## 1. System Architecture Overview

```mermaid
graph TB
    subgraph CLIENT["Client Process"]
        CLI["CobraHandler\n(CLI REPL)"]
        CH["CacheHandler\n(CNode tree)"]
        CL["Client\n(gRPC stubs)"]
        CBS["Callback Server\n(gRPC, localhost)"]
        CLI --> CH
        CH --> CL
        CL --> CBS
    end

    subgraph METASERVER["MetaServer Process"]
        MSG["MetaServer GRPCHandler"]
        MS["MetaServer\n(in-memory state)"]
        MSJ["metaserver_state.json\n(persistent)"]
        MSG --> MS
        MS --> MSJ
    end

    subgraph FILESERVER["FileServer Process(es)"]
        FSH["FileServer GRPCHandler"]
        FS["FileServer\n(inode map)"]
        FSA["ACL Store\n(.acl files)"]
        FSD["DirShares\n(fileserver_shares.json)"]
        FSCB["Callback Notifier"]
        FSH --> FS
        FS --> FSA
        FS --> FSD
        FS --> FSCB
    end

    subgraph DISK["Local Filesystem"]
        DATA["fileserver_data/\n  └── username/\n       ├── .acl\n       ├── .trash/\n       └── subdirs..."]
    end

    CL -- "gRPC (TLS opt.)" --> MSG
    CL -- "gRPC (TLS opt.)" --> FSH
    FSCB -- "gRPC Invalidate" --> CBS
    FS -- "reads/writes" --> DISK
    MS -- "RegisterFileServer\nHeartbeat" --> FSH
```

---

## 2. Component & Package Map

```mermaid
graph LR
    subgraph cmd
        CMDClient["cmd/client/\nmain.go"]
        CMDFileServer["cmd/fileserver/\nmain.go"]
        CMDMetaServer["cmd/metaserver/\nmain.go"]
    end

    subgraph internal
        domain["internal/domain\ntypes.go\n(FID, Inode, ACL,\nFileServerInfo)"]
        client["internal/client\nclient.go\ncache_handler.go\ncobrahandler.go\nmsclient.go\ncallback_server.go"]
        fileserver["internal/fileserver\nfileserver.go\nhandler.go\nmsclient.go\naclstore.go\nfilescanner.go\ncallback_server.go"]
        metaserver["internal/metaserver\nmetaserver.go\nhandler.go"]
        certs["internal/certs\n(TLS CA cert)"]
    end

    subgraph api["api (protobuf)"]
        pbFS["api/fileserver\n*.proto"]
        pbMS["api/metaserver\n*.proto"]
        pbCB["api/callback\n*.proto"]
    end

    CMDClient --> client
    CMDFileServer --> fileserver
    CMDMetaServer --> metaserver

    client --> domain
    client --> pbFS
    client --> pbMS
    client --> pbCB
    client --> certs

    fileserver --> domain
    fileserver --> pbFS
    fileserver --> pbMS
    fileserver --> pbCB
    fileserver --> certs

    metaserver --> domain
    metaserver --> pbMS
```

---

## 3. Startup Flows

### 3a. MetaServer Startup

```mermaid
flowchart TD
    A([cmd/metaserver/main.go]) --> B[NewMetaServer\nstateFile path]
    B --> C{stateFile\nexists?}
    C -- Yes --> D[loadState\nJSON unmarshal]
    C -- No --> E[Start empty\nmaps]
    D --> F[Validate fileservers:\nset missing heartbeat timestamps\nset missing status = healthy]
    F --> G[GRPCHandler = NewGRPCHandler\nwraps MetaServer]
    E --> G
    G --> H[grpc.NewServer\nRegister MetaServerServer]
    H --> I[StartHeartbeatMonitor\ngoroutine every 5s]
    I --> J[grpc.Serve\nblocks on port]

    subgraph HeartbeatMonitor["Heartbeat Monitor Goroutine"]
        I --> K[ticker every 5s]
        K --> L[markStaleFileServersLocked\ncheck nowUnix - lastHeartbeat > 30s]
        L --> M{changed?}
        M -- Yes --> N[saveStateLocked\natomic JSON write]
        M -- No --> K
    end
```

### 3b. FileServer Startup

```mermaid
flowchart TD
    A([cmd/fileserver/main.go]) --> B[NewFileServer\nserverID, rootDir, useTLS, msAddr]
    B --> C{rootDir\nexists on disk?}
    C -- Yes --> D[FileScanner.loadExistingData\nDFS scan rootDir]
    D --> E[Build inode map\nfrom disk\nrestore ACLs,\nrestore children]
    E --> F[LoadDirShares\nfileserver_shares.json]
    C -- No --> G[os.MkdirAll rootDir]
    G --> H[Init empty Shared map]
    F --> I[GRPCHandler = NewGRPCHandler\nwraps FileServer]
    H --> I
    I --> J[grpc.NewServer\nRegister FileServerServer]
    J --> K[RegisterWithMetaServer\nselfAddr]
    K --> L{success?}
    L -- Yes --> M[StartMetaServerSync\nbackground goroutine]
    L -- No --> M
    M --> N[grpc.Serve\nblocks on port]

    subgraph MetaServerSync["MetaServerSync Goroutine"]
        M --> O[ticker every 3s\nretry / heartbeat]
        O --> P{registered?}
        P -- No --> Q[RegisterWithMetaServer]
        P -- Yes --> R{heartbeatInterval\nelapsed?}
        R -- Yes --> S[HeartbeatWithMetaServer]
        S --> O
        Q --> O
    end
```

### 3c. Client Startup & Root Selection

```mermaid
flowchart TD
    A([cmd/client/main.go]) --> B[NewClient\nusername, useTLS]
    B --> C[GetRoots\nmsAddr via gRPC]
    C --> D[MetaServer.GetRoots\ncheck if user exists]
    D --> E{user exists\nin MS?}
    E -- No --> F[Assign user to\nleast-loaded healthy FS\nsave state]
    E -- Yes --> G[Collect own root +\nshared roots]
    F --> G
    G --> H[Display root list\nto user via CLI]
    H --> I[User selects root\nown / shared]
    I --> J[SetRootUser & SetRootPath]
    J --> K[NavigateToFileServer\nMetaServer.Navigate RPC]
    K --> L{access\nallowed?}
    L -- No --> H
    L -- Yes --> M[FS address returned]
    M --> N[startCallbackServer\nlocalhost random port]
    N --> O[Client.Connect\nFileServer.RegisterClient RPC]
    O --> P{success?}
    P -- No --> Q[Error / retry]
    P -- Yes --> R[rootFID set\ncurrentFID = rootFID]
    R --> S[NewCacheHandler\npopulate root from ListFiles]
    S --> T[NewCobraHandler\nsetup commands]
    T --> U[CobraHandler.Start\ninteractive REPL loop]
```

---

## 4. File System Bootstrapping

```mermaid
flowchart TD
    A[FileScanner.loadExistingData] --> B[os.ReadDir rootDir]
    B --> C{For each entry\nin rootDir}
    C --> D[Is it a directory?\nuserDir level]
    D -- Yes --> E[Create user root Inode\nFID = serverID + inodeID + gen 1\nLoadACL from .acl file]
    E --> F[fs.users username = rootFID\nfs.inodes FID = rootInode]
    F --> G[DFS recurse into userDir]
    G --> H{entry type?}
    H -- dir --> I[Create dir Inode\nLoadACL from .acl]
    H -- file --> J[Create file Inode\nsize from os.Stat]
    I --> K[Append to parent.Children\nfs.inodes FID = inode]
    J --> K
    K --> G
    D -- No --> G
    G --> L[getOrCreateTrashDirLocked\nfor each user]
    L --> M[nextInodeID = max+1]
```

---

## 5. Core File Operations

### 5a. Create File / Directory

```mermaid
sequenceDiagram
    actor User
    participant CLI as CobraHandler
    participant CH as CacheHandler
    participant CL as Client
    participant FS as FileServer GRPCHandler
    participant FSCore as FileServer Core

    User->>CLI: create myfile.txt / mkdir mydir
    CLI->>CH: CreateFile(s) / CreateDirectory(s)
    CH->>CL: CreateFile(name) / CreateDirectory(name)
    CL->>FS: CreateFile gRPC {name, rootUser, parentFID, type}
    FS->>FSCore: checkStorageQuota(rootUser)
    alt quota exceeded
        FSCore-->>FS: error
        FS-->>CL: {success:false, error}
        CL-->>CH: error
        CH-->>CLI: error
        CLI-->>User: Error message
    end
    FS->>FSCore: CreateFile(parentFID, name, rootUser, type)
    FSCore->>FSCore: validate parent exists & is dir
    FSCore->>FSCore: idempotent check: name exists? return existing FID
    FSCore->>FSCore: block .trash reserved name
    FSCore->>FSCore: block creation inside trash
    FSCore->>FSCore: os.Create / os.Mkdir on OSPath
    FSCore->>FSCore: inherit ACL from parent (deep copy)
    FSCore->>FSCore: store new Inode in fs.inodes
    FSCore->>FSCore: append newFID to parent.Children
    FSCore->>FSCore: atomic nextInodeID++
    FSCore-->>FS: newFID
    FS-->>CL: {success:true, fid}
    CL-->>CH: FileInfo{FID, name, type, size=0}
    CH->>CH: Add CNode to curr.children map
    CH-->>CLI: FileInfo
    CLI-->>User: "File/Directory created"
```

### 5b. Upload File (Streaming)

```mermaid
sequenceDiagram
    actor User
    participant CLI as CobraHandler
    participant CH as CacheHandler
    participant CL as Client
    participant FS as FileServer GRPCHandler
    participant FSCore as FileServer Core

    User->>CLI: upload /local/path
    CLI->>CH: Upload(path)
    CH->>CL: Upload(path)
    CL->>CL: os.Stat(path)
    alt is directory
        CL->>CL: uploadRecursive(path, currentFID)
        note over CL: For each entry: recurse dirs, uploadFileInternal for files
    else is file
        CL->>CL: uploadFileInternal(path, currentFID)
    end

    Note over CL,FS: Single file upload detail:
    CL->>FS: CreateFile gRPC {name, type=FILE, parentFID}
    FS-->>CL: {success, fid}
    CL->>FS: UploadFile stream open
    loop read 4MB chunks
        CL->>FS: Send {chunk, offset, name, user, parentFID}
        FS->>FSCore: WriteFile(parentFID, name, offset, chunk)
        FSCore->>FSCore: os.OpenFile + WriteAt
        FSCore->>FSCore: update size up parent chain
    end
    CL->>FS: stream EOF / CloseAndRecv
    FS->>FSCore: GetFileHash(parentFID, name) compare old vs new
    FS->>FSCore: NotifyFileUpdated(parentFID, name, uploadUser)
    FS-->>CL: {success:true}
    CL-->>CH: FID
    CH->>CH: Add CNode to curr.children\nupdate ancestor sizes
    CH-->>CLI: nil error
    CLI-->>User: "Uploaded successfully"
```

### 5c. Download File (Streaming)

```mermaid
sequenceDiagram
    actor User
    participant CLI as CobraHandler
    participant CH as CacheHandler
    participant CL as Client
    participant FS as FileServer GRPCHandler

    User->>CLI: download name
    CLI->>CH: Download(name)
    CH->>CL: Download(name)
    CL->>CL: parse dirPath / baseName
    CL->>FS: ListDir(parentFID)
    FS-->>CL: entries[]
    CL->>CL: find target entry by baseName
    alt is directory
        CL->>CL: downloadRecursive(parentFID, entry, ./Download)
        note over CL: os.MkdirAll, ListDir each dir, recurse
    else is file
        CL->>FS: DownloadFile stream {name, parentFID}
        loop receive 4MB chunks
            FS-->>CL: {chunk, offset, success}
            CL->>CL: file.WriteAt(chunk, offset)
        end
        FS-->>CL: EOF
    end
    CL-->>CH: nil error
    CH-->>CLI: nil error
    CLI-->>User: "Downloaded to ./Download/"
```

### 5d. Read File (with Cache)

```mermaid
flowchart TD
    A[User: read filename] --> B[CobraHandler.read cmd]
    B --> C[CacheHandler.ReadFile s]
    C --> D{CNode exists in\ncurr.children?}
    D -- No --> E[Error: file not found]
    D -- Yes --> F{type == File?}
    F -- No --> E
    F -- Yes --> G{contentCached == true?}
    G -- Yes --> H[os.ReadFile CacheDir/contentUID\ncache HIT]
    H --> I[Return data]
    G -- No --> J[contentUID = new UUID\ncache MISS]
    J --> K[downloadFileInternalAs\npull from FileServer\nsave to .cache/UUID]
    K --> L[contentCached = true]
    L --> M[os.ReadFile .cache/UUID]
    M --> I
    I --> N[CLI prints file contents]
```

### 5e. Delete File / Directory

```mermaid
flowchart TD
    A[User: delete name] --> B[CacheHandler.DeleteFile s recursive]
    B --> C[Client.DeleteFile s recursive]
    C --> D[ListFiles to find FID by name]
    D --> E[FileServer.DeleteFile gRPC\nFID, rootUser, recursive]
    E --> F[FileServer.DeleteFile Core]
    F --> G{FID is user root?}
    G -- Yes --> H[Error: cannot delete root]
    G -- No --> I{FID is trash dir?}
    I -- Yes --> H
    I -- No --> J[validateDeletePermissions\ninode.ACL.Owner == rootUser?]
    J -- No --> K[Error: permission denied]
    J -- Yes --> L{dir with children\nand NOT recursive?}
    L -- Yes --> M[Error: use -r flag]
    L -- No --> N[collectInodesToDelete\npost-order DFS]
    N --> O[Phase 3: os.RemoveAll\neach inode path\nchildren first]
    O --> P{OS deletion\nsucceeds?}
    P -- No --> Q[Error: stop before memory update]
    P -- Yes --> R[Phase 4: delete from\nfs.inodes map\ndelete from trashMeta]
    R --> S[removeFromParent\nunlink from parent.Children]
    S --> T[Success response]
    T --> U[CacheHandler: delete from curr.children\nrecursiveDelete if dir]
```

### 5f. Change Directory (cd)

```mermaid
flowchart TD
    A[User: cd path] --> B[CacheHandler.ChangeDirectory s]
    B --> C{s == .trash or\nstarts with .trash/}
    C -- Yes --> D[Error: use show_trash]
    C -- No --> E{s == slash?}
    E -- Yes --> F[curr = root\nChangeCurrentFID root.fid\npopulateCurrentDirCache]
    E -- No --> G{s == dotdot?}
    G -- Yes --> H{curr == root?}
    H -- Yes --> I[Return RETURN_TO_METASERVER\nCobraHandler signals exit\nback to root selection]
    H -- No --> J[curr = curr.parent\nChangeCurrentFID parent.fid\npopulateCurrentDirCache]
    G -- No --> K{dirNode exists in\ncurr.children AND is dir?}
    K -- No --> L[Error: not found]
    K -- Yes --> M[curr = dirNode\nChangeCurrentFID dirNode.fid]
    M --> N[populateCurrentDirCache\nListFilesAt from server\nrebuild children map]
    N --> O[Success]
    F --> O
    J --> O
```

---

## 6. Trash Operations

### 6a. Trash (Soft Delete)

```mermaid
sequenceDiagram
    actor User
    participant CLI as CobraHandler
    participant CH as CacheHandler
    participant CL as Client
    participant FS as FileServer GRPCHandler
    participant FSCore as FileServer Core

    User->>CLI: trash name [-r]
    CLI->>CH: TrashFile(name, recursive)
    CH->>CL: TrashFile(name, recursive)
    CL->>CL: ListFiles() find FID by name
    CL->>FS: TrashFile gRPC {fid, rootUser, recursive}
    FS->>FSCore: TrashFile(fid, rootUser, recursive)
    FSCore->>FSCore: block if fid == userRoot
    FSCore->>FSCore: block if inode IS trash dir
    FSCore->>FSCore: validateDeletePermissions(owner check)
    FSCore->>FSCore: getOrCreateTrashDirLocked
    FSCore->>FSCore: block if already in trash
    FSCore->>FSCore: uniqueNameInDirLocked (avoid collisions)
    FSCore->>FSCore: os.Rename inode.OSPath -> trash/finalName
    FSCore->>FSCore: store trashMeta[fid] = {originalParentFID, originalName}
    FSCore->>FSCore: removeFromParent(inode)
    FSCore->>FSCore: inode.Parent = trashInode
    FSCore->>FSCore: append fid to trashInode.Children
    FSCore->>FSCore: updateSubtreePathsLocked
    FSCore-->>FS: trashedName
    FS-->>CL: {success, trashedName}
    CL-->>CH: trashedName
    CH->>CH: delete curr.children[name]
    CH-->>CLI: nil error
    CLI-->>User: "Moved 'name' to trash"
```

### 6b. Restore from Trash

```mermaid
flowchart TD
    A[User: restore name] --> B[CacheHandler.RestoreFile name]
    B --> C[Client.ShowTrash\nget trash entries]
    C --> D[Find FID by name in trash]
    D --> E[Client.RestoreFile\nFileServer.RestoreFile gRPC]
    E --> F[FSCore.RestoreFile fid rootUser]
    F --> G{inode.ACL.Owner\n== rootUser?}
    G -- No --> H[Error: permission denied]
    G -- Yes --> I{inode.Parent\n== trashInode?}
    I -- No --> J[Error: not in trash]
    I -- Yes --> K{trashMeta[fid]\nexists?}
    K -- No --> L[Error: restore metadata missing]
    K -- Yes --> M{originalParentFID\nexists in fs.inodes?}
    M -- Yes --> N[targetParent = parent inode]
    M -- No --> O[targetParent = user root]
    N --> P[uniqueNameInDirLocked\navoid collisions]
    O --> P
    P --> Q[os.Rename trash/name -> parent/finalName]
    Q --> R[removeFromParent unlink from trash]
    R --> S[inode.Parent = targetParent\nappend FID to targetParent.Children\nupdateSubtreePathsLocked]
    S --> T[delete trashMeta fid]
    T --> U[CacheHandler: populateNodeCache root]
    U --> V[User: Restored 'name']
```

### 6c. Clear Trash / Delete from Trash

```mermaid
flowchart TD
    A[User: clear_trash] --> B[CacheHandler.ClearTrash]
    B --> C[Client.ShowTrash\nget all entries]
    C --> D{for each entry}
    D --> E[Client.DeleteFile\nFileServer.DeleteFile recursive=true]
    E --> F{success?}
    F -- Yes --> G[deleted++]
    F -- No --> H[failed list append]
    G --> D
    H --> D
    D --> I{all done}
    I --> J[populateNodeCache root\nrefresh cache]
    J --> K[Report deleted count / errors]

    AA[User: delete name -t] --> BB[CacheHandler.DeleteFromTrash name]
    BB --> CC[Client.ShowTrash find FID]
    CC --> DD[FileServer.DeleteFile\nfid recursive=true]
    DD --> EE[populateNodeCache root]
    EE --> FF[Success]
```

---

## 7. Sharing Flows

### 7a. Share a Directory

```mermaid
sequenceDiagram
    actor Owner
    participant CLI as CobraHandler
    participant CH as CacheHandler
    participant CL as Client
    participant FS as FileServer GRPCHandler
    participant FSCore as FileServer Core
    participant MS as MetaServer GRPCHandler

    Owner->>CLI: sharewith targetUser
    CLI->>CH: Share(targetUser)
    CH->>CL: Share(targetUser)
    CL->>FS: Share gRPC {username, fid=currentFID, shareWith}
    FS->>FSCore: Share(username, shareWith, dirFID)
    FSCore->>FSCore: verify dirInode.Type == Directory
    FSCore->>FSCore: verify dirInode.ACL.Owner == username
    FSCore->>FSCore: reject self-share
    FSCore->>FSCore: check already shared (idempotent)
    FSCore->>FSCore: collectSubtreeInodes(dirInode) DFS
    loop for each inode in subtree
        FSCore->>FSCore: append shareWith to inode.ACL.Shared
        FSCore->>FSCore: SaveACL(inodePath, inode.ACL)
    end
    FSCore->>FSCore: fs.Shared[dirPath] append shareWith
    FSCore->>FSCore: SaveDirShares() fileserver_shares.json
    FSCore->>MS: RootShare RPC {owner, name, path, shareWith}
    MS->>MS: validate owner & shareWith exist
    MS->>MS: check duplicate share
    MS->>MS: shared[shareWith] append SharedDirEntry
    MS->>MS: saveStateLocked() metaserver_state.json
    MS-->>FSCore: success
    FSCore-->>FS: nil error
    FS-->>CL: {success:true}
    CL-->>CLI: nil error
    CLI-->>Owner: "Shared successfully with targetUser"
```

### 7b. Unshare a Directory

```mermaid
flowchart TD
    A[User: unsharewith targetUser] --> B[CacheHandler.Unshare targetUser]
    B --> C[Client.Unshare\nFileServer.Unshare gRPC]
    C --> D[FSCore.Unshare username unshare_with dirFID]
    D --> E{owner check\ndirInode.ACL.Owner?}
    E -- No --> F[Error: Only owner can unshare]
    E -- Yes --> G{unshare_with in\ndirInode.ACL.Shared?}
    G -- No --> H[Error: user not in shared list]
    G -- Yes --> I[collectSubtreeInodes DFS]
    I --> J{for each inode}
    J --> K[remove unshare_with from inode.ACL.Shared]
    K --> L[SaveACL inodePath]
    L --> J
    J --> M[remove from fs.Shared dirPath map]
    M --> N[SaveDirShares]
    N --> O[RootUnshare RPC to MetaServer]
    O --> P[MS: remove SharedDirEntry from shared map]
    P --> Q[MS: saveStateLocked]
    Q --> R[Success]
```

---

## 8. Cache System

### 8a. CNode Tree Structure

```mermaid
graph TD
    ROOT["CNode: root\nName=mydrive\nType=Directory\nfid=rootFID"]
    F1["CNode: project/\nType=Directory\nfid=FID1"]
    F2["CNode: notes.txt\nType=File\ncontentCached=false\ncontentUID=''"]
    F3["CNode: report.pdf\nType=File\ncontentCached=true\ncontentUID=uuid-abc"]
    TRASH["CNode: .trash\nType=Directory"]
    F4["CNode: old.txt\nType=File\n(in trash)"]

    ROOT --> F1
    ROOT --> F2
    ROOT --> TRASH
    F1 --> F3
    TRASH --> F4

    style ROOT fill:#4a90d9,color:#fff
    style TRASH fill:#e74c3c,color:#fff
    style F3 fill:#27ae60,color:#fff
```

**Cache Rules:**
- `populateCurrentDirCache()` is called on every `cd` — fetches fresh listing from server; preserves existing subtrees by name match.
- `ReadFile()`: cache HIT → read `.cache/UUID`; cache MISS → download from FS, save UUID file, set `contentCached=true`.
- `InvalidateFileByFID()`: called by callback server on remote file update — sets `contentCached=false`, deletes `.cache/UUID`.
- On `delete/trash`: node is removed from `curr.children` directly.

### 8b. Cache Invalidation (Callback)

```mermaid
sequenceDiagram
    actor UserB
    participant FSH as FileServer Handler
    participant FSCore as FileServer Core
    participant FSCB as Callback Notifier
    participant CBS as Client A's Callback Server
    participant CHA as Client A CacheHandler
    actor UserA

    UserB->>FSH: WriteFile / UploadFile
    FSH->>FSCore: WriteFile(...) / NotifyFileUpdated(parentFID, name, userB)
    FSCore->>FSCB: NotifyFileUpdated(parentFID, name, originUser=userB)
    FSCB->>FSCB: fs.mu.RLock\nget parentInode + changedInode
    FSCB->>FSCB: snapshotNotifyTargetsForDirLocked\nfilter: same currentDirFID, active session, != originUser
    loop for each target
        FSCB->>CBS: gRPC Invalidate {fid=changedFID} (goroutine)
    end
    CBS->>CHA: InvalidateFileByFID(fid)
    CHA->>CHA: findNodeByFID DFS in CNode tree
    CHA->>CHA: remove .cache/UUID file
    CHA->>CHA: contentCached=false, contentUID=""
    CBS-->>UserA: print "[NOTIFY] File updated by another user. Cache invalidated: path"
```

**Session Lifecycle:**
- Session created/updated on `RegisterClient` → `UpsertClientSession`
- Activity updated on `ChangeDir`, `UploadFile`
- Session expires after 5 min of inactivity (`activeSessionTTL`)
- After 3 consecutive callback failures → session pruned

---

## 9. Heartbeat & Stale Detection

```mermaid
stateDiagram-v2
    [*] --> Registered
    Registered --> Healthy: RegisterFileServer / Heartbeat
    Healthy --> Stale: lastHeartbeat > 30s ago\n(markStaleFileServersLocked)
    Stale --> Healthy: Heartbeat received
    Stale --> Stale: still no heartbeat
    Healthy --> Healthy: periodic Heartbeat
    note right of Stale: Navigate → unavailable\nNew users cannot route here
    note right of Healthy: Navigate → routable\nNew users assigned here
```

```mermaid
sequenceDiagram
    participant FS as FileServer msclient
    participant MS as MetaServer Handler
    participant MON as Heartbeat Monitor goroutine

    loop every retryInterval (default 3s)
        alt not registered
            FS->>MS: RegisterFileServer RPC\n{address, users[], sharedDirs[]}
            MS->>MS: upsert fileserver info\nmark healthy, update users
            MS-->>FS: {success:true}
        else registered AND heartbeatInterval elapsed
            FS->>MS: Heartbeat RPC {address}
            MS->>MS: update lastHeartbeatUnix\nmark status=healthy
            MS-->>FS: {success:true}
        end
    end

    loop every 5s (checkInterval)
        MON->>MS: markStaleFileServersLocked(nowUnix)
        note over MS: for each FS: nowUnix - lastHeartbeat > 30s → status=stale
        MS->>MS: saveStateLocked if changed
    end
```

---

## 10. MetaServer State Machine

```mermaid
flowchart TD
    subgraph MetaServerState["MetaServer In-Memory State"]
        FS_MAP["fileservers: map uint64 -> FileServerInfo\n{address, userCount, lastHeartbeatUnix, status}"]
        USER_MAP["users: map string -> uint64\n{username -> fsID}"]
        SHARED_MAP["shared: map string -> SharedDirEntry[]\n{username -> [{owner,path,displayName}]}"]
    end

    RegisterFS["RegisterFileServer RPC"]
    RegisterFS --> |"new FS"| ADD_FS[fsID = nextFsID++\nadd to fileservers map]
    RegisterFS --> |"re-register"| UPD_FS[update address\nreset heartbeat, status=healthy]
    RegisterFS --> |"reconcile users"| SYNC_USR[remove users not in req\nadd/verify new users\nrebuild shared entries]
    SYNC_USR --> SAVE[saveStateLocked]
    ADD_FS --> SAVE
    UPD_FS --> SAVE

    GetRoots["GetRoots RPC"]
    GetRoots --> |"user not known"| ASSIGN[getLeastLoadedHealthyFS\nusers map assign\nshared map init\nfsInfo.UserCount++]
    ASSIGN --> SAVE
    GetRoots --> |"user known"| RETURN_ROOTS[own root + shared roots]

    Navigate["Navigate RPC"]
    Navigate --> AUTH{user exists?\nrootUser exists?\nrootFS healthy?\naccess allowed?}
    AUTH -- all ok --> ROUTE[return rootFS.Address]
    AUTH -- fail --> ERR[error response]

    Share["RootShare RPC"]
    Share --> |"validate & add"| SHARED_MAP

    Unshare["RootUnshare RPC"]
    Unshare --> |"validate & remove"| SHARED_MAP
```

---

## 11. ACL & Persistence Layer

```mermaid
flowchart TD
    subgraph DiskLayout["Disk Layout (rootDir)"]
        ROOT_DIR["fileserver_data/"]
        USER_DIR["  umang/"]
        ACL1["    .acl  (JSON)"]
        PROJ_DIR["    project/"]
        ACL2["      .acl  (JSON)"]
        FILE1["      report.pdf"]
        TRASH_DIR["    .trash/"]
        OLD_FILE["      old.txt"]
        SHARES_JSON["  fileserver_shares.json"]
        MS_STATE["metaserver_state.json"]
    end

    subgraph ACLFormat
        ACL_JSON["{
  \"owner\": \"umang\",
  \"shared\": [\"romit\", \"alice\"]
}"]
    end

    subgraph SharesFormat
        SHARES_FORMAT["{
  \"shares\": {
    \"umang/project\": [\"romit\"]
  }
}"]
    end

    subgraph MSStateFormat
        MS_FORMAT["{
  \"fileservers\": { \"0\": {\"address\":\"...\", ...} },
  \"users\": { \"umang\": 0 },
  \"shared\": { \"romit\": [{\"owner\":\"umang\", ...}] },
  \"next_fs_id\": 1
}"]
    end

    subgraph AtomicWrite["Atomic Write Pattern"]
        W1[Write to .tmp file]
        W2[os.Rename .tmp to final path]
        W1 --> W2
    end
```

**ACL propagation on Share:**
- DFS collect all inodes in subtree
- For each inode: `inode.ACL.Shared = append(...)`, then `SaveACL(relativePath, ACL)`
- Separate: `fs.Shared[dirPath] = append(...)`, then `SaveDirShares()`
- Finally: `RootShare` RPC to MetaServer

**ACL loading on startup:**
- `FileScanner` calls `LoadACL(username, path)` for each directory found on disk
- If `.acl` missing → default ACL (owner = username, Shared = [])
- New files inherit parent ACL via deep copy (no reference sharing)

---

## 12. Full Request Lifecycle (Navigate + File Op)

```mermaid
sequenceDiagram
    actor User
    participant CLI as Client CLI
    participant MS as MetaServer
    participant FS as FileServer

    User->>CLI: dvfs --username alice --ms localhost:50050
    CLI->>MS: GetRoots(alice)
    MS-->>CLI: [{owner:alice,path:alice,displayName:mydrive}, {owner:bob,path:bob/shared, ...}]
    CLI-->>User: "Select root: 1) mydrive  2) bob/shared"
    User->>CLI: select 1 (mydrive)
    CLI->>MS: Navigate(username=alice, rootUser=alice)
    MS->>MS: check alice in users\ncheck alice's FS is healthy
    MS-->>CLI: {success, address:localhost:50051}
    CLI->>FS: RegisterClient{username=alice, rootUser=alice, rootPath=alice, callbackAddr}
    FS->>FS: GetUserRoot(alice, alice)\ngetOrCreateTrashDirLocked
    FS->>FS: UpsertClientSession
    FS-->>CLI: {success, userRootFid}
    CLI->>CLI: NewCacheHandler(rootFID)\nListFiles from FS
    CLI-->>User: "dvfs> " (REPL ready)

    User->>CLI: read notes.txt
    CLI->>CLI: CacheHandler.ReadFile(notes.txt)
    alt cache hit
        CLI-->>User: file contents from .cache/UUID
    else cache miss
        CLI->>FS: DownloadFile(name=notes.txt, parentFID)
        FS-->>CLI: stream chunks
        CLI->>CLI: save to .cache/new-UUID
        CLI-->>User: file contents
    end

    User->>CLI: upload report.pdf
    CLI->>FS: CreateFile{report.pdf, FILE}
    FS-->>CLI: {fid}
    CLI->>FS: UploadFile stream {chunks}
    FS->>FS: WriteFile chunks\nNotifyFileUpdated

    Note over FS,CLI: If another client (bob) is in same dir:
    FS->>CLI: (Bob's client) gRPC Invalidate{fid}
    CLI-->>User: "[NOTIFY] File updated by another user"
```

---

## 13. Data Model

```mermaid
classDiagram
    class FID {
        +string FileServerID
        +uint64 InodeID
        +uint64 GenerationNumber
        +String() string
        +ToProto() pbFID
        +FIDFromProto(pbFID) FID
    }

    class ACL {
        +string Owner
        +string[] Shared
    }

    class Inode {
        +FID FID
        +InodeType Type
        +string Name
        +string OSPath
        +ACL ACL
        +FID[] Children
        +uint64 Size
        +Inode Parent
    }

    class FileServerInfo {
        +string Address
        +int UserCount
        +int64 LastHeartbeatUnix
        +string Status
    }

    class MetaServer {
        +map[uint64]FileServerInfo fileservers
        +map[string]uint64 users
        +map[string]SharedDirEntry[] shared
        +uint64 nextFsID
        +string stateFile
        +sync.RWMutex mu
    }

    class SharedDirEntry {
        +string Owner
        +string Path
        +string DisplayName
    }

    class FileServer {
        +string serverID
        +string rootDir
        +map[string]Inode inodes
        +map[string]FID users
        +uint64 nextInodeID
        +bool useTLS
        +map[string]trashEntry trashMeta
        +string msAddr
        +map[string]string[] Shared
        +map[string]clientSession sessions
    }

    class CNode {
        +string Name
        +InodeType Type
        +FID fid
        +uint64 Size
        +map[string]CNode children
        +bool contentCached
        +string contentUID
        +CNode parent
    }

    class CacheHandler {
        +CNode root
        +CNode curr
        +Client client
    }

    class clientSession {
        +string username
        +string callbackAddress
        +string rootFID
        +string currentDirFID
        +time.Time lastSeenAt
        +int consecutiveFailures
    }

    Inode --> FID : has
    Inode --> ACL : has
    Inode --> Inode : parent
    Inode --> FID : children[]
    MetaServer --> FileServerInfo : fileservers map
    MetaServer --> SharedDirEntry : shared map
    FileServer --> Inode : inodes map
    FileServer --> clientSession : sessions map
    CacheHandler --> CNode : root/curr
    CNode --> CNode : parent
    CNode --> CNode : children map
```

---

## Key Design Decisions

| Concern | Decision |
|---|---|
| **Inode identity** | FID = serverID + inodeID + generationNumber (globally unique) |
| **Metadata storage** | In-memory inode map; ACL per-directory; dirShares JSON; MS state JSON |
| **Concurrency** | `sync.RWMutex` on FileServer and MetaServer; atomic inode ID increment |
| **Trash model** | Soft delete via OS rename; restore metadata in-memory only (lost on restart) |
| **ACL inheritance** | New files deep-copy parent ACL; Share/Unshare propagates via subtree DFS |
| **Cache** | CNode tree mirrors remote FS; file content cached as UUID files in `.cache/`; invalidated via push callback |
| **FS ↔ MS sync** | FileServer registers on startup and sends heartbeats; MS marks stale after 30s of silence |
| **Stream ops** | Upload/Download use 4MB streaming chunks via gRPC server/client streaming |
| **Path resolution** | Client tracks currentFID; ChangeDir resolves relative paths via server gRPC; Cache resolves paths locally via CNode tree traversal |
| **TLS** | Optional, CA cert embedded in `internal/certs`; applied consistently client→FS, client→MS, FS callback→client |
