import * as net from 'net';
// TCP related types and interfaces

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
type DynBuf = {
    data: Buffer // capacity
    start: number // start of real data
    length: number // length of existing data
}

// TCP related functions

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

function bufpop(buf: DynBuf, len: number): void {
    buf.data.copyWithin(0, len, buf.start + buf.length) // this method is not optimal because src and dst can overlap
    buf.length = (buf.start + buf.length) - len
    buf.start = 0
}

function bufpush(buf: DynBuf, data: Buffer): void {
    const newLen = buf.length + data.length
    let free_tail_space = buf.data.length - (buf.start + buf.length)
    if (newLen > free_tail_space) {
        // grow the capacity by the power of two
        let cap = Math.max(buf.data.length, 32)
        while (cap < newLen) {
            cap *= 2
        }
        const grown = Buffer.alloc(cap)
        buf.data.copy(grown, 0, buf.start)
        buf.start = 0
        buf.data = grown
    }
    data.copy(buf.data, buf.start + buf.length, 0)
    buf.length = newLen
}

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
async function soAccept(listener: TCPListener): Promise<TCPConn> {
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
            const conn: TCPConn = soInit(socket)
            resolve(conn)
            return;
        }

        // Otherwise, store the callbacks. 
        // The next 'connection' event will trigger this resolve.
        listener.acceptor = { resolve: resolve, reject: reject };
    });
}



// step 1 : types and structure


// a parsed http request

type HTTPreq = {
    method: string
    uri: Buffer
    version: string
    headers: Buffer[]

    // uri and headers are not guaranteed to be ASCII or UTF-8 strings that's why
    // we use Buffer while http is plaintext
}

// an http response
type HTTPres = {
    code: number
    headers: Buffer[]
    body: BodyReader
}

// an interface for reading/writing data from/to http body

type BodyReader = {
    // Content-Length is -1 if unknown
    length: number
    // read data return empty buffer after EOF
    read: () => Promise<Buffer>
}

// HTTPError class

class HTTPError extends Error {
    constructor(public code: number, message: string) {
        super(message);
        this.name = 'HTTPError';
    }
}

// step 2 : the server loop

async function serveClient(conn: TCPConn): Promise<void> {
    const buf: DynBuf = { data: Buffer.alloc(0), length: 0, start: 0 }
    while (true) {
        // try to get 1 msg
        const msg: null | HTTPreq = cutMessage(buf)
        if (!msg) {
            // read some more data
            const data = await soRead(conn)
            bufpush(buf, data)
            // EOF 
            if (data.length === 0 && buf.length === 0) {
                return // no more requests
            }
            if (data.length === 0) {
                throw new HTTPError(400, 'Unexpected EOF.')
            }
            // got some data
            continue
        }
        // process the msg and send the response
        const reqBody: BodyReader = readerFromReq(conn, buf, msg)
        const res: HTTPres = await handleReq(msg, reqBody)
        await writeHTTPResp(conn, res)
        console.log(msg.version)
        // close connection if HTTP/1.0
        if (msg.version === '1.0') {
            return
        }
        // make sure that the request body is consumed completely*
        while ((await reqBody.read()).length > 0) { }
        // loop for IO
    }
}

async function newConn(conn: TCPConn): Promise<void> {
    try {
        await serveClient(conn)
    }
    catch (exc) {
        if (exc instanceof HTTPError) {
            // send an error response
            const resp: HTTPres = {
                code: exc.code,
                headers: [],
                body: readerFromMemory(Buffer.from(exc.message + '\n'))
            }
            try {
                await writeHTTPResp(conn, resp);
            } catch (exc) { /* ignore */ }
        }
    }
    finally {
        conn.socket.destroy()
    }
}

// step 3 : split the header

// the maximum length of an HTTP header
const kMaxHeaderLen = 1024 * 8;

function cutMessage(buf: DynBuf): null | HTTPreq {
    const data = buf.data.subarray(buf.start, buf.start + buf.length);
    const idx = data.indexOf('\r\n\r\n');

    if (idx < 0) {
        // Case 1: Header incomplete, but buffer already exceeds limit
        if (buf.length >= kMaxHeaderLen) {
            throw new HTTPError(413, 'Header is too large');
        }
        return null; // Need more data
    }

    // Header size includes the '\r\n\r\n' (4 bytes)
    const headerLen = idx + 4;

    // Case 2: Header is complete, but it exceeds max allowed size
    if (headerLen > kMaxHeaderLen) {
        throw new HTTPError(413, 'Header is too large');
    }

    // Parse & remove the header
    const msg = parseHTTPReq(data.subarray(0, headerLen));
    bufpop(buf, headerLen);
    return msg;
}

// parse http request header

function parseHTTPReq(data: Buffer): HTTPreq {
    // split into lines by CRLF
    const lines: Buffer[] = splitLines(data)
    // destrucutre request line
    const [method, uri, version] = parseRequestLine(lines[0])
    const headers: Buffer[] = []
    for (let i = 1; i < lines.length; i++) {
        if(lines[i].length == 0){
            break
        }
        const h = Buffer.from(lines[i]);    // copy
        if (!validateHeader(h)) {
            console.log(h.toString())
            throw new HTTPError(400, 'Bad field')
        }
        headers.push(h)
    }

    // the header ends by an empty line
    console.assert(lines[lines.length - 1].length === 0);

    return { method: method, uri: Buffer.from(uri), version: version, headers: headers }
}

function splitLines(data: Buffer): Buffer[] {
    const delimiter = "\r\n"
    let lines: Buffer[] = []
    let idx = data.indexOf(delimiter)
    while (idx > -1) {
        // we are creating an using different windows
        // the actual Buffer in memory remains intact
        let line = data.subarray(0, idx)
        lines.push(line)
        // we are reassigning the variable data, we did not mutate the actual Buffer in memory
        data = data.subarray(idx + delimiter.length)
        idx = data.indexOf(delimiter)
    }
    return lines
}

function parseRequestLine(data: Buffer): [string, string, string] {
    const pieces = data.toString().split(" ")
    const res: [string, string, string] = ["", "", ""]
    for (let i = 0; i < 3; i++) {
        if (pieces[i].length > 0) {
            res[i] = pieces[i]
        }
    }
    return res
}
function validateHeader(line: Buffer): boolean {
    const COLON = 0x3a; // ASCII ':'
    const SPACE = 0x20; // ASCII ' '
    const TAB = 0x09;   // ASCII '\t'

    // Strip trailing \r and \n from the end of the line
    let end = line.length;
    while (end > 0 && (line[end - 1] === 0x0a || line[end - 1] === 0x0d)) {
        end--;
    }
    line = line.subarray(0, end);

    // 1. Must contain a colon
    const colonIdx = line.indexOf(COLON);
    if (colonIdx <= 0) return false; 

    // 2. NO whitespace right before the colon
    const charBeforeColon = line[colonIdx - 1];
    if (charBeforeColon === SPACE || charBeforeColon === TAB) {
        return false;
    }

    // 3. Validate Field-Name (token characters only)
    for (let i = 0; i < colonIdx; i++) {
        if (!isTokenChar(line[i])) return false;
    }

    // 4. Validate Field-Value characters (printable ASCII + TAB)
    for (let i = colonIdx + 1; i < line.length; i++) {
        const b = line[i];
        if ((b < 0x20 && b !== TAB) || b === 0x7f) {
            return false;
        }
    }

    return true;
}
function isTokenChar(b: number): boolean {
    return (
        (b >= 0x61 && b <= 0x7a) || // a-z
        (b >= 0x41 && b <= 0x5a) || // A-Z
        (b >= 0x30 && b <= 0x39) || // 0-9
        b === 0x21 || b === 0x23 || b === 0x24 || b === 0x25 || // ! # $ %
        b === 0x26 || b === 0x27 || b === 0x2a || b === 0x2b || // & ' * +
        b === 0x2d || b === 0x2e || b === 0x5e || b === 0x5f || // - . ^ _
        b === 0x60 || b === 0x7c || b === 0x7e                  // ` | ~
    );
}

// step 5: read the body

function readerFromReq(conn: TCPConn, buf: DynBuf, req: HTTPreq): BodyReader {
    let bodyLen = -1
    const contentLen = fieldGet(req.headers, 'Content-Length')
    if (contentLen) {
        bodyLen = parseInt(contentLen.toString('latin1'))
        if (isNaN(bodyLen)) {
            throw new HTTPError(400, 'bad Content-Length.')
        }
    }
    const bodyAllowed = !(req.method == "GET" || req.method == "HEAD")
    const chunked = fieldGet(req.headers, 'Transfer-Encoding')
        ?.equals(Buffer.from('chunked')) || false
    if (!bodyAllowed && (bodyLen > 0 || chunked)) {
        throw new HTTPError(400, 'Body not allowed')
    }
    if (!bodyAllowed) {
        bodyLen = 0
    }

    if (bodyLen >= 0) {
        // "Content-Length" is present
        return readerFromConnLength(conn, buf, bodyLen);
    } else if (chunked) {
        // chunked encoding
        throw new HTTPError(501, 'TODO');
    } else {
        // read the rest of the connection
        throw new HTTPError(501, 'TODO');
    }

}

function fieldGet(headers: Buffer[], key: string): null | Buffer {
    const targetKey = key.toLowerCase();

    for (const header of headers) {
        const headerStr = header.toString('utf-8');
        const colonIdx = headerStr.indexOf(':');

        if (colonIdx === -1) continue;

        // Extract and normalize the key part
        const headerKey = headerStr.slice(0, colonIdx).trim().toLowerCase();

        if (headerKey === targetKey) {
            // Extract the value part after the colon and trim leading/trailing whitespace
            const valueStr = headerStr.slice(colonIdx + 1).trim();
            return Buffer.from(valueStr);
        }
    }

    return null;
}

// BodyReader from a socket with a known length

function readerFromConnLength(
    conn: TCPConn, buf: DynBuf, remain: number): BodyReader {
    return {
        length: remain,
        read: async (): Promise<Buffer> => {
            if (remain == 0) {
                return Buffer.from('') // EOF
            }
            if (buf.length == 0) {
                // try to get some more data
                const data = await soRead(conn)
                if (data.length === 0) {
                    // more data expected
                    throw new HTTPError(400, 'Unexpected EOF from HTTP body')
                }
                bufpush(buf, data)
            }
            // consume data from the buffer
            // ensures we don't consume more than content length (remain)
            const consume = Math.min(buf.length, remain)
            remain -= consume
            const data = Buffer.from(buf.data.subarray(buf.start, buf.start + consume))
            bufpop(buf, consume)
            return data
        }
    }
}
// Step 6: The Request Handler
async function handleReq(req: HTTPreq, body: BodyReader): Promise<HTTPres> {
    // act on the request URI
    let resp: BodyReader
    switch(req.uri.toString('latin1')){
        case '/echo':
            // HTTP echo server
            resp = body
            break
        default: 
            resp = readerFromMemory(Buffer.from('hello world.\n'));
            break
    }
    return {
        code: 200,
        headers: [Buffer.from('Server: my_first_http_server')],
        body: resp
    }
}

// BodyReader from in-memory data

function readerFromMemory(data: Buffer): BodyReader {
    let done = false
    return {
        length: data.length,
        read: async (): Promise<Buffer>=>{
            if(done){
                return Buffer.from('') // EOF
            }
            else{
                done = true
                return data
            }
        }
    }
}

//The read() function returns the full data on the first call and returns EOF after that. This is useful for responding with something small and already fits in memory.

// step 7: send the response

// send an HTTP response through the socket

async function writeHTTPResp(conn: TCPConn, resp: HTTPres): Promise<void> {
    if(resp.body.length < 0){
        throw new Error('TODO: chunked encoding');
    }
    // add the Content-Length header
    console.assert(!fieldGet(resp.headers, "Content-Length"))
    resp.headers.push(Buffer.from(`Content-Length: ${resp.body.length}`))

    // write the header
    await soWrite(conn, encodeHTTPResp(resp))

    // write the body

    while(true){
        const data = await resp.body.read()
        if(data.length === 0){
            break
        }
        await soWrite(conn, data)
    }
    

}

function encodeHTTPResp(resp: HTTPres): Buffer {
    // 1. Build the status line: HTTP-version SP status-code SP reason-phrase CRLF
    const version = 'HTTP/1.1';
    const statusCode = resp.code;
    const reasonPhrase = getReasonPhrase(statusCode);
    
    const statusLine = `${version} ${statusCode} ${reasonPhrase}\r\n`;

    // 2. Convert status line to Buffer
    const parts: Buffer[] = [Buffer.from(statusLine, 'utf-8')];

    // 3. Append each header line followed by CRLF
    for (const header of resp.headers) {
        parts.push(header);
        parts.push(Buffer.from('\r\n', 'ascii'));
    }

    // 4. Append the final empty line CRLF to mark the end of headers (\r\n\r\n)
    parts.push(Buffer.from('\r\n', 'ascii'));

    // 5. Combine all parts into a single response header Buffer
    return Buffer.concat(parts);
}

// Standard HTTP Reason Phrases mapping helper
function getReasonPhrase(code: number): string {
    const statusCodes: Record<number, string> = {
        200: 'OK',
        201: 'Created',
        204: 'No Content',
        301: 'Moved Permanently',
        302: 'Found',
        400: 'Bad Request',
        403: 'Forbidden',
        404: 'Not Found',
        413: 'Payload Too Large',
        500: 'Internal Server Error',
    };
    return statusCodes[code] || 'OK';
}


const listener: TCPListener=soListen(1234)
while(true){
    const conn: TCPConn = await soAccept(listener)
    if(conn){
        console.log("new connection from "+conn.socket.remoteAddress+":"+conn.socket.remotePort)
        newConn(conn).catch(() => {});  // don't await
    }
}