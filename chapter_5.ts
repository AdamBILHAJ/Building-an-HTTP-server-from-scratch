import * as net from 'net';

// goals:
// we will use the last chapters promise based accept and connection queue logic
// we will implement chapter 5's simple echo server and message handling logic
// at the end we will optimize :
// 1- the Buffers to reduce complexity
// 1- unbounded connection queue

// **types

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
type DynBuf = {
    data: Buffer // capacity
    start: number // start of real data
    length: number // length of existing data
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

// returns an empty buffer after EOF
function soRead(conn: TCPConn): Promise<Buffer> {
    console.assert(!conn.reader);     // no concurrent calls

    return new Promise((resolve, reject) => {
        // if the connection is not readable, complete the promise now.
        if (conn.err) {
            reject(conn.err);
            return;
        }
        if (conn.ended) {
            resolve(Buffer.from(''));   // EOF
            return;
        }

        // save the promise callbacks
        conn.reader = { resolve: resolve, reject: reject }
        // and resume the 'data' event to fulfill the promise later.
        conn.socket.resume();
    })
}

function soWrite(conn: TCPConn, data: Buffer): Promise<void> {
    console.assert(data.length > 0)
    return new Promise((resolve, reject) => {
        if (conn.err) {
            reject(conn.err)
            return
        }
        // Remove ': Error' and let TS infer the type
        conn.socket.write(data, (err) => {
            if (err) {
                reject(err);
            } else {
                resolve();
            }
        })
    })
}

function cutMessage(buf: DynBuf): Buffer | null {
    // messages are seperated by '\n'
    let idx: number = buf.data.subarray(buf.start, buf.start+buf.length).indexOf('\n')
    if (idx < 0) {
        return null // not complete
    }
    idx +=buf.start
    let mlen = (idx + 1) - buf.start
    let msg: Buffer
    if(buf.start >= (buf.data.length/2)){
        msg = Buffer.from(buf.data.subarray(buf.start, idx + 1))
        bufpop(buf, idx + 1) // remove the message from buffer
    }
    else{
        msg = buf.data.subarray(buf.start, idx + 1)
        buf.start += mlen
        buf.length -= mlen
    }
    return msg
}

function bufpop(buf: DynBuf, len: number): void {
    buf.data.copyWithin(0, len, buf.start+buf.length) // this method is not optimal because src and dst can overlap
    buf.length = (buf.start + buf.length) - len
    buf.start = 0
}

function bufpush(buf: DynBuf, data: Buffer):void{
    const newLen = buf.length + data.length
    let free_tail_space= buf.data.length - (buf.start +buf.length)
    if(newLen > free_tail_space){
        // grow the capacity by the power of two
        let cap = Math.max(buf.data.length, 32)
        while(cap < newLen){
            cap *=2
        }
        const grown = Buffer.alloc(cap)
        buf.data.copy(grown , 0,buf.start)
        buf.start = 0
        buf.data = grown
    }
    data.copy(buf.data,buf.start+buf.length,0)
    buf.length = newLen
}


async function serveClient(conn: TCPConn):Promise<void> {
    const buf: DynBuf = {data: Buffer.alloc(0),start: 0, length: 0}
    while(true){
        // try to get 1 message from buffer
        const msg:null|Buffer=cutMessage(buf)
        if(!msg){
            const data = await soRead(conn)
            if(data.length === 0){
                await soWrite(conn,Buffer.from('Bye\n'))
                conn.socket.destroy()
                return
            }
            bufpush(buf,data)
            continue
        } 
        // process the message and send the response
        if(msg.toString().trim()==='quit'){
            await soWrite(conn,Buffer.from('Bye\n'))
            conn.socket.destroy()
            return
        }
        else{
            const reply = Buffer.concat([Buffer.from('Echo: '),msg])
            await soWrite(conn,reply)
        }
    }
} // loop for messages



const listener: TCPListener = soListen(1234)
while (true) {
    const conn: TCPConn = await soAccept(listener)
    if (conn) {
        console.log("new connection from " + conn.socket.remoteAddress + ":" + conn.socket.remotePort)
        serveClient(conn) // without await => in the background
    }
    
}
