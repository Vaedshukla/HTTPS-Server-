# #!/usr/bin/env python3
# import json
# import traceback

# def handle_data_request(req, path, method, cors_headers):
#     try:
#         # Paths like /data/<id>
#         if path.startswith('/data/'):
#             item_id = path[len('/data/'):]
#         else:
#             return prepend_headers(
#                 make_response(
#                     404,
#                     'Not Found',
#                     json.dumps({'error': 'path not found'}),
#                     headers={'Content-Type': 'application/json'}
#                 ),
#                 cors_headers
#             )

#         if method == 'GET':
#             return prepend_headers(
#                 handle_get_data_id(req, item_id),
#                 cors_headers
#             )

#         elif method in ('PUT', 'PATCH'):
#             return prepend_headers(
#                 handle_put_data(req, item_id),
#                 cors_headers
#             )

#         elif method == 'DELETE':
#             return prepend_headers(
#                 handle_delete_data(req, item_id),
#                 cors_headers
#             )

#         # Fallback Not Found
#         return prepend_headers(
#             make_response(
#                 404,
#                 'Not Found',
#                 json.dumps({'error': 'not found'}),
#                 headers={'Content-Type': 'application/json'}
#             ),
#             cors_headers
#         )

#     except Exception as e:
#         log('Internal server error:', e)
#         traceback.print_exc()
#         return prepend_headers(
#             make_response(
#                 500,
#                 'Internal Server Error',
#                 json.dumps({'error': 'internal server error'}),
#                 headers={'Content-Type': 'application/json'}
#             ),
#             cors_headers
#         )


# def prepend_headers(response_bytes, extra_headers):
#     try:
#         head, sep, body = response_bytes.partition(b'\r\n\r\n')
#         header_lines = head.split(b'\r\n')

#         # Add extra headers
#         for key, value in extra_headers.items():
#             header_lines.append(f"{key}: {value}".encode())

#         # Reassemble response
#         new_head = b'\r\n'.join(header_lines)
#         return new_head + b'\r\n\r\n' + body

#     except Exception as e:
#         print("Error in prepend_headers:", e)
#         return response_bytes


# def handle_connection(conn, addr):
#     try:
#         req = recv_request(conn)
#         if req is None:
#             conn.close()
#             return

#         # Logging: simple
#         log(f'{addr[0]}:{addr[1]} "{req.method} {req.path} {req.version}"')

#         resp = route_request(req)
#         conn.sendall(resp)

#     except Exception as e:
#         log('Error handling connection:', e)
#         try:
#             conn.sendall(
#                 make_response(
#                     500,
#                     'Internal Server Error',
#                     'Internal Server Error'
#                 )
#             )
#         except:
#             pass

# #Main server loop 


# import socket
# import threading

# HOST = '0.0.0.0'
# PORT = 8080

# def start_server():
#     print(f"Server running on http://localhost:{PORT}")

#     with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
#         s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
#         s.bind((HOST, PORT))
#         s.listen()

#         while True:
#             conn, addr = s.accept()
#             thread = threading.Thread(target=handle_connection, args=(conn, addr))
#             thread.daemon = True
#             thread.start()

# if __name__ == "__main__":
#     start_server()



#!/usr/bin/env python3
"""
Minimal HTTP/1.1 server (single-file)
- Listens on PORT (default 8080)
- Parses request-line, headers, body (Content-Length)
- Routes:
    GET  /                 -> welcome text
    GET  /echo?message=... -> returns {"echo": "..."}
    POST /data             -> accept JSON, store, return id (201)
    GET  /data             -> return all stored items (JSON)
    GET  /data/:id         -> return item by id
    PUT  /data/:id         -> replace item
    DELETE /data/:id       -> delete item
- Returns proper status line + headers (Date, Content-Type, Content-Length, Server)
- Handles 200, 201, 400, 404, 405, 500
- Bonus: threaded concurrency, CORS header, optional static serving (/static/...)
"""
import socket
import threading
import json
import os
import mimetypes
from datetime import datetime, timezone
from urllib.parse import urlparse, parse_qs, unquote

HOST = '0.0.0.0'
PORT = int(os.environ.get('PORT', 8080))
RECV_BUFFER = 8192
SERVER_NAME = 'TinyPyHTTP/0.1'
STATIC_DIR = os.path.join(os.getcwd(), 'static')  # create ./static if you want static files

# In-memory store
DATA_STORE = {}
NEXT_ID = 1
DATA_LOCK = threading.Lock()

# --------- Helpers ----------

def now_rfc1123():
    now = datetime.now(timezone.utc)
    return now.strftime('%a, %d %b %Y %H:%M:%S GMT')

def log(*args, **kwargs):
    print(f"[{datetime.utcnow().isoformat()}]", *args, **kwargs)

# Build HTTP response bytes
def make_response(status_code=200, reason='OK', body=b'', headers=None):
    if headers is None:
        headers = {}
    if isinstance(body, str):
        body = body.encode('utf-8')
    headers = dict(headers)  # copy
    headers.setdefault('Date', now_rfc1123())
    headers.setdefault('Server', SERVER_NAME)
    headers.setdefault('Content-Length', str(len(body)))
    if not any(k.lower() == 'content-type' for k in headers):
        headers.setdefault('Content-Type', 'text/plain; charset=utf-8')
    status_line = f'HTTP/1.1 {status_code} {reason}\r\n'
    header_block = ''.join(f'{k}: {v}\r\n' for k, v in headers.items())
    return (status_line + header_block + '\r\n').encode('iso-8859-1') + body

# Read a full HTTP request: headers until \r\n\r\n then body according to Content-Length
def recv_request(conn):
    data = b''
    try:
        while b'\r\n\r\n' not in data:
            chunk = conn.recv(RECV_BUFFER)
            if not chunk:
                break
            data += chunk
            if len(data) > 10 * 1024 * 1024:
                break
        if not data:
            return None
        header_part, sep, rest = data.partition(b'\r\n\r\n')
        header_text = header_part.decode('iso-8859-1')
        lines = header_text.split('\r\n')
        request_line = lines[0] if lines else ''
        try:
            method, raw_path, version = request_line.split()
        except ValueError:
            # Malformed request line, return None to close connection gracefully
            return None

        headers = {}
        for line in lines[1:]:
            if ':' in line:
                k, v = line.split(':', 1)
                headers[k.strip().lower()] = v.strip()
        body = rest
        content_length = int(headers.get('content-length', '0') or '0')
        to_read = content_length - len(body)
        while to_read > 0:
            chunk = conn.recv(min(RECV_BUFFER, to_read))
            if not chunk:
                break
            body += chunk
            to_read -= len(chunk)
        return {
            'method': method.upper(),
            'raw_path': raw_path,
            'version': version,
            'headers': headers,
            'body': body
        }
    except Exception:
        # any parsing error: treat as no request
        return None


# ---------- Handlers ----------

def handle_root(req):
    return make_response(200, 'OK', 'Welcome to TinyPyHTTP server!', headers={'Content-Type': 'text/plain; charset=utf-8'})

def handle_echo(req, query):
    message = query.get('message', [''])[0]
    return make_response(200, 'OK', json.dumps({'echo': message}), headers={'Content-Type': 'application/json'})

def handle_get_all_data(req):
    with DATA_LOCK:
        items = list(DATA_STORE.values())
    return make_response(200, 'OK', json.dumps(items), headers={'Content-Type': 'application/json'})

def handle_get_data_id(req, item_id):
    with DATA_LOCK:
        item = DATA_STORE.get(item_id)
    if item is None:
        return make_response(404, 'Not Found', json.dumps({'error': 'not found'}), headers={'Content-Type': 'application/json'})
    return make_response(200, 'OK', json.dumps(item), headers={'Content-Type': 'application/json'})

def handle_post_data(req):
    global NEXT_ID
    try:
        payload = req['body'].decode('utf-8') if req['body'] else ''
        obj = json.loads(payload) if payload else {}
    except Exception:
        return make_response(400, 'Bad Request', json.dumps({'error': 'invalid json'}), headers={'Content-Type': 'application/json'})
    with DATA_LOCK:
        item_id = str(NEXT_ID)
        NEXT_ID += 1
        obj['id'] = item_id
        DATA_STORE[item_id] = obj
    return make_response(201, 'Created', json.dumps({'id': item_id}), headers={'Content-Type': 'application/json'})

def handle_put_data(req, item_id):
    try:
        payload = req['body'].decode('utf-8') if req['body'] else ''
        obj = json.loads(payload) if payload else {}
    except Exception:
        return make_response(400, 'Bad Request', json.dumps({'error': 'invalid json'}), headers={'Content-Type': 'application/json'})
    with DATA_LOCK:
        if item_id not in DATA_STORE:
            return make_response(404, 'Not Found', json.dumps({'error': 'not found'}), headers={'Content-Type': 'application/json'})
        obj['id'] = item_id
        DATA_STORE[item_id] = obj
    return make_response(200, 'OK', json.dumps({'ok': True}), headers={'Content-Type': 'application/json'})

def handle_delete_data(req, item_id):
    with DATA_LOCK:
        if item_id not in DATA_STORE:
            return make_response(404, 'Not Found', json.dumps({'error': 'not found'}), headers={'Content-Type': 'application/json'})
        del DATA_STORE[item_id]
    return make_response(200, 'OK', json.dumps({'ok': True}), headers={'Content-Type': 'application/json'})

def serve_static(path):
    # path begins with /static/
    rel = path[len('/static/'):]
    rel = unquote(rel)
    fs_path = os.path.join(STATIC_DIR, rel)
    # prevent directory traversal
    if not os.path.abspath(fs_path).startswith(os.path.abspath(STATIC_DIR)):
        return make_response(403, 'Forbidden', 'Forbidden')
    if not os.path.exists(fs_path) or not os.path.isfile(fs_path):
        return make_response(404, 'Not Found', 'Not Found')
    mime, _ = mimetypes.guess_type(fs_path)
    mime = mime or 'application/octet-stream'
    with open(fs_path, 'rb') as f:
        body = f.read()
    return make_response(200, 'OK', body, headers={'Content-Type': mime})

# Inject extra headers (like CORS) into an existing response bytes
def prepend_headers(response_bytes, extra_headers):
    try:
        head, sep, body = response_bytes.partition(b'\r\n\r\n')
        head_text = head.decode('iso-8859-1')
        lines = head_text.split('\r\n')
        status_line = lines[0]
        existing_headers = {}
        for h in lines[1:]:
            if ':' in h:
                k, v = h.split(':', 1)
                existing_headers[k.strip()] = v.strip()
        # merge
        for k, v in extra_headers.items():
            existing_headers[k] = v
        header_block = ''.join(f'{k}: {v}\r\n' for k, v in existing_headers.items())
        return (status_line + '\r\n' + header_block + '\r\n').encode('iso-8859-1') + body
    except Exception:
        return response_bytes

# ---------- Router ----------

def route_request(req):
    cors_headers = {'Access-Control-Allow-Origin': '*'}
    parsed = urlparse(req['raw_path'])
    path = parsed.path
    query = parse_qs(parsed.query)
    method = req['method']

    try:
        # static
        if method == 'GET' and path.startswith('/static/'):
            return prepend_headers(serve_static(path), cors_headers)

        if method == 'GET' and path == '/':
            return prepend_headers(handle_root(req), cors_headers)

        if method == 'GET' and path == '/echo':
            return prepend_headers(handle_echo(req, query), cors_headers)

        if path == '/data':
            if method == 'GET':
                return prepend_headers(handle_get_all_data(req), cors_headers)
            if method == 'POST':
                return prepend_headers(handle_post_data(req), cors_headers)
            return prepend_headers(make_response(405, 'Method Not Allowed', 'Method Not Allowed'), cors_headers)

        if path.startswith('/data/'):
            item_id = path[len('/data/'):]
            if method == 'GET':
                return prepend_headers(handle_get_data_id(req, item_id), cors_headers)
            if method in ('PUT', 'PATCH'):
                return prepend_headers(handle_put_data(req, item_id), cors_headers)
            if method == 'DELETE':
                return prepend_headers(handle_delete_data(req, item_id), cors_headers)

        return prepend_headers(make_response(404, 'Not Found', json.dumps({'error': 'not found'}), headers={'Content-Type': 'application/json'}), cors_headers)
    except Exception as e:
        log('Internal server error:', e)
        return prepend_headers(make_response(500, 'Internal Server Error', json.dumps({'error': 'internal server error'}), headers={'Content-Type': 'application/json'}), cors_headers)

# ---------- Connection handling ----------

def handle_connection(conn, addr):
    try:
        req = recv_request(conn)
        if req is None:
            conn.close()
            return
        log(f'{addr[0]}:{addr[1]} "{req["method"]} {req["raw_path"]} {req["version"]}"')
        resp = route_request(req)
        conn.sendall(resp)
    except Exception as e:
        log('Error handling connection:', e)
        try:
            conn.sendall(make_response(500, 'Internal Server Error', 'Internal Server Error'))
        except Exception:
            pass
    finally:
        try:
            conn.shutdown(socket.SHUT_RDWR)
        except Exception:
            pass
        conn.close()

# ---------- Server loop ----------

def start_server(host=HOST, port=PORT):
    log(f'Starting server on {host}:{port} (static dir: {STATIC_DIR})')
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        s.bind((host, port))
        s.listen(128)
        while True:
            conn, addr = s.accept()
            t = threading.Thread(target=handle_connection, args=(conn, addr), daemon=True)
            t.start()

if __name__ == '__main__':
    start_server()
