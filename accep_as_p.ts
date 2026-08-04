import * as net from 'net';

// a promise based API for TCP sockets

type TCPConn = {
    // the js socket object
    socket: net.Socket
    // from the 'error' event
    err: Error | null
    // EOF , from the end event
    ended: boolean
    // the callbacks of the promise of the current read
    reader: null | {
        resolve: (value: Buffer) => void,
        reject
        : (reason: Error) => void
    }
    // the promises resolve/reject callbacks are sotred in TCPConn.reader field
    // if not null either a value or an error. 
}

// wrapper from net.Socket

function soInit(socket: net.Socket): TCPConn {
    const conn: TCPConn = {
        socket: socket,
        err: null,
        ended: false,
        reader: null
    }
    socket.on('data', (data: Buffer) => {
        console.assert(conn.reader !== null, "Received a 'data' event, but no read operation was waiting (conn.reader is null).");
        // pause data until next read
        socket.pause()
        // fulfill the promise for the current read
        conn.reader!.resolve(data)
        conn.reader = null

    })
    socket.on('end', () => {
        // this also fulfills the current read
        conn.ended = true
        if (conn.reader) {
            conn.reader.resolve(Buffer.from('')) // EOF
            conn.reader = null
        }
    })
    socket.on('error', (err) => {
        // errors are also delivered to the current read
        conn.err = err
        if (conn.reader) {
            conn.reader.reject(err)
            conn.reader = null
        }
    })
    return conn
}
// 1. Define the Wrapper Type
type TCPListener = {
    server: net.Server;                  // The underlying Node.js server
    err: null | Error;                   // Stored server error, if any
    
    // A queue of client sockets that connected *before* our code called soAccept
    backlog: net.Socket[];               
    
    // The active, pending promise's callbacks waiting for a connection
    acceptor: null | {
        resolve: (conn: TCPConn) => void;
        reject: (reason: Error) => void;
    };
};

// 2. Initialize and bind the server (Old-school callback/event setup)
function soListen(port: number, host: string = '127.0.0.1'): TCPListener {
    const server = net.createServer({
        pauseOnConnect: true, // Crucial! Keeps client sockets paused until we read them
    });

    const listener: TCPListener = {
        server: server,
        err: null,
        backlog: [],
        acceptor: null,
    };

    // When a client connects
    server.on('connection', (socket: net.Socket) => {
        if (listener.acceptor) {
            // SCENARIO A: A loop is actively waiting (awaiting soAccept)
            const conn = soInit(socket); // Create the TCPConn wrapper from Step 2
            listener.acceptor.resolve(conn);
            listener.acceptor = null;    // Reset the slot
        } else {
            // SCENARIO B: No one is waiting yet. Queue the socket up.
            listener.backlog.push(socket);
        }
    });

    // Handle system/binding errors (e.g., EADDRINUSE)
    server.on('error', (err: Error) => {
        listener.err = err;
        if (listener.acceptor) {
            listener.acceptor.reject(err);
            listener.acceptor = null;
        }
    });

    // Start listening on the port
    server.listen(port, host);

    return listener;
}

// 3. The Promise Producer (Converting events to a pull-based async API)
function soAccept(listener: TCPListener): Promise<TCPConn> {
    console.assert(!listener.acceptor, "Cannot call soAccept concurrently on the same listener");

    return new Promise((resolve, reject) => {
        // If the server crashed or failed to bind previously, reject immediately
        if (listener.err) {
            reject(listener.err);
            return;
        }

        // If there is already a socket waiting in our backlog, consume it immediately
        if (listener.backlog.length > 0) {
            const socket = listener.backlog.shift()!; // Remove first socket from queue
            const conn = soInit(socket);
            resolve(conn);
            return;
        }

        // Otherwise, store the callbacks. 
        // The next 'connection' event will trigger this resolve.
        listener.acceptor = { resolve: resolve, reject: reject };
    });
}

const listener: TCPListener=soListen(1234)
while(true){
    const conn: TCPConn = await soAccept(listener)
    if(conn){
        console.log("new connection from "+conn.socket.remoteAddress+":"+conn.socket.remotePort)
    }
}
