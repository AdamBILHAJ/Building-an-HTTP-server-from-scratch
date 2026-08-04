import * as net from "net"



// accepting a new connection: 
// unfortunately there is no accept() function

function newConn(socket: net.Socket): void {
    console.log("new connection", socket.remoteAddress, socket.remotePort)
    // socket events (peer) 

    socket.on('end', () => {
    console.log('EOF received from client.');
    
    // The client closed its write stream, but we can still write to it!
    socket.write("Server: I hear you loud and clear. Pushing final logs...\n");
    
    // Now we explicitly close our side too
    setTimeout(() => {
        console.log("Server closing its half of the connection.");
        socket.end(); 
    }, 3000); // Wait 3 seconds before shutting down completely
});
    socket.on('data', (data: Buffer) => {
        console.log('data: ' + data)
        socket.write(data) // echo back the data

        // actively closed the connection if the data contains 'q'
        if (data.includes('q')) {
            console.log('closing.');
            socket.end();   // this will send FIN and send EOF.
        }
    })




}

let server = net.createServer({allowHalfOpen: true})
// server events
server.on('connection', newConn) // invoke the callback func (newConn) with a new connection as an arg
server.on('error', (err) => { throw err }) // throw exception and terminate the program


// bind and listen
server.listen({ host: '127.0.0.1', port: 1234 })