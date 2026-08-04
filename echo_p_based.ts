import * as net from "net"

// The net module doesn’t provide a promise-based API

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

async function newConn(socket: net.Socket): Promise<void> {
    console.log('new connection', socket.remoteAddress, socket.remotePort);
    try {
        await serveClient(socket)
    } catch (exc) {
        console.error('exception:', exc);
    }
    finally {
        socket.destroy()
    }


}
//echo server
async function serveClient(socket: net.Socket): Promise<void> {
    const conn: TCPConn = soInit(socket)
    while (true) {
        const data = await soRead(conn)
        if (data.length === 0) {
            console.log('connection ended')
            break
        }
        console.log('data', data);
        await soWrite(conn, data)
    }

}
// since the data event is paused until we read from a socket, the socket should be paused by default
const server = net.createServer(
    { pauseOnConnect: true, }// required by `TCPConn`
)
// server events
server.on('connection', newConn) // invoke the callback func (newConn) with a new connection as an arg
server.on('error', (err) => { throw err }) // throw exception and terminate the program
// bind and listen
server.listen({ host: '127.0.0.1', port: 1234 })

