// SPDX-License-Identifier: BSD-3-Clause

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <assert.h>
#include <sys/types.h>
#include <unistd.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <sys/sendfile.h>
#include <sys/eventfd.h>
#include <libaio.h>
#include <errno.h>
#include <signal.h>
#include <stdint.h>

#include "aws.h"
#include "utils/util.h"
#include "utils/debug.h"
#include "utils/sock_util.h"
#include "utils/w_epoll.h"

/*
 * Pending-connection queue for listen(). The starter value (5) makes the
 * kernel drop SYNs as soon as ~100 clients connect at once, and those
 * clients then wait for TCP retransmits (1 s, 3 s, 7 s...).
 */
#define AWS_LISTEN_BACKLOG	1024

/* server socket file descriptor */
static int listenfd;

/* epoll file descriptor */
static int epollfd;

/*
 * Every connection is registered in epoll twice: its socket (data.ptr = conn)
 * and, while it serves a dynamic file, its eventfd (data.ptr = conn | AIO_TAG).
 * malloc returns aligned memory, so bit 0 of a real pointer is always 0.
 */
#define AIO_TAG		((uintptr_t)1)

static void *aio_tag(struct connection *conn)
{
	return (void *)((uintptr_t)conn | AIO_TAG);
}

/* Results of the non-blocking send helpers. */
enum io_result {
	IO_DONE,	/* everything was sent */
	IO_AGAIN,	/* the socket is full, wait for the next EPOLLOUT */
	IO_ERROR	/* the peer is gone or the call failed */
};

static int aws_on_path_cb(http_parser *p, const char *buf, size_t len)
{
	struct connection *conn = (struct connection *)p->data;

	if (len >= sizeof(conn->request_path))
		return -1;

	memcpy(conn->request_path, buf, len);
	conn->request_path[len] = '\0';
	conn->have_path = 1;

	return 0;
}

static void connection_prepare_send_reply_header(struct connection *conn)
{
	snprintf(conn->send_buffer, sizeof(conn->send_buffer),
		 "HTTP/1.1 200 OK\r\n"
		 "Content-Length: %zu\r\n"
		 "Connection: close\r\n"
		 "Content-Type: text/html\r\n\r\n", conn->file_size);

	conn->send_len = strlen(conn->send_buffer);
	conn->send_pos = 0;
}

static void connection_prepare_send_404(struct connection *conn)
{
	snprintf(conn->send_buffer, sizeof(conn->send_buffer),
		 "HTTP/1.1 404 Not Found\r\n"
		 "Content-Length: 0\r\n"
		 "Connection: close\r\n\r\n");

	conn->send_len = strlen(conn->send_buffer);
	conn->send_pos = 0;
}

static enum resource_type connection_get_resource_type(struct connection *conn)
{
	/* The path must start with the folder, not just contain its name. */
	if (strncmp(conn->request_path, "/" AWS_REL_STATIC_FOLDER,
		    strlen("/" AWS_REL_STATIC_FOLDER)) == 0)
		conn->res_type = RESOURCE_TYPE_STATIC;
	else if (strncmp(conn->request_path, "/" AWS_REL_DYNAMIC_FOLDER,
			 strlen("/" AWS_REL_DYNAMIC_FOLDER)) == 0)
		conn->res_type = RESOURCE_TYPE_DYNAMIC;
	else
		conn->res_type = RESOURCE_TYPE_NONE;

	return conn->res_type;
}

/* Stop watching the socket (used while an async read is in flight). */
static int epoll_mute_ptr(int fd, void *ptr)
{
	struct epoll_event ev;

	ev.events = 0;
	ev.data.ptr = ptr;

	return epoll_ctl(epollfd, EPOLL_CTL_MOD, fd, &ev);
}

struct connection *connection_create(int sockfd)
{
	struct connection *conn = calloc(1, sizeof(struct connection));

	DIE(!conn, "calloc failed\n");

	conn->fd = -1;
	conn->eventfd = -1;
	conn->sockfd = sockfd;
	conn->ctx = 0;
	conn->piocb[0] = &conn->iocb;
	conn->res_type = RESOURCE_TYPE_NONE;
	conn->state = STATE_INITIAL;

	return conn;
}

/*
 * The only place where a connection is freed. Callers mark a connection as
 * STATE_CONNECTION_CLOSED and handle_client() / handle_aio_event() call this
 * as their last action, so nothing touches 'conn' afterwards.
 */
void connection_remove(struct connection *conn)
{
	if (w_epoll_remove_ptr(epollfd, conn->sockfd, conn) < 0)
		ERR("w_epoll_remove_ptr socket");
	close(conn->sockfd);

	if (conn->eventfd >= 0) {
		w_epoll_remove_ptr(epollfd, conn->eventfd, aio_tag(conn));
		close(conn->eventfd);
	}

	/* io_destroy waits for an in-flight read that still points into 'conn'. */
	if (conn->ctx)
		io_destroy(conn->ctx);

	if (conn->fd >= 0)
		close(conn->fd);

	free(conn);

	dlog(LOG_DEBUG, "Connection closed\n");
}

void handle_new_connection(void)
{
	struct sockaddr_in addr;
	socklen_t addrlen = sizeof(addr);
	int sockfd = accept(listenfd, (SSA *) &addr, &addrlen);

	if (sockfd < 0) {
		/* EAGAIN, ECONNABORTED, EMFILE...: the server keeps running. */
		ERR("accept");
		return;
	}

	int flags = fcntl(sockfd, F_GETFL);

	if (flags < 0 || fcntl(sockfd, F_SETFL, flags | O_NONBLOCK) < 0) {
		ERR("fcntl");
		close(sockfd);
		return;
	}

	struct connection *conn = connection_create(sockfd);

	if (w_epoll_add_ptr_in(epollfd, sockfd, conn) < 0) {
		ERR("w_epoll_add_ptr_in");
		close(sockfd);
		free(conn);
		return;
	}

	dlog(LOG_DEBUG, "New connection on socket %d\n", sockfd);
}

/* Reads whatever is available without blocking. */
void receive_data(struct connection *conn)
{
	size_t room = sizeof(conn->recv_buffer) - 1;

	while (conn->recv_len < room) {
		ssize_t n = recv(conn->sockfd, conn->recv_buffer + conn->recv_len,
				 room - conn->recv_len, 0);

		if (n > 0) {
			conn->recv_len += n;
			continue;
		}

		if (n < 0 && errno == EINTR)
			continue;

		if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK))
			break;

		/* n == 0 (peer closed) or a real error */
		if (n == 0 && conn->recv_len > 0)
			break;	/* half-closed after sending the request: still answer */

		dlog(LOG_DEBUG, "Peer closed or recv failed\n");
		conn->state = STATE_CONNECTION_CLOSED;
		return;
	}

	conn->recv_buffer[conn->recv_len] = '\0';
	conn->state = STATE_RECEIVING_DATA;
}

int connection_open_file(struct connection *conn)
{
	struct stat st;

	conn->fd = open(conn->filename, O_RDONLY);
	if (conn->fd < 0) {
		dlog(LOG_DEBUG, "Cannot open %s\n", conn->filename);
		return -1;
	}

	if (fstat(conn->fd, &st) < 0 || !S_ISREG(st.st_mode)) {
		close(conn->fd);
		conn->fd = -1;
		return -1;
	}

	conn->file_size = st.st_size;
	conn->file_pos = 0;
	conn->async_read_len = 0;
	connection_prepare_send_reply_header(conn);

	return 0;
}

int parse_header(struct connection *conn)
{
	http_parser_settings settings_on_path = {
		.on_message_begin = 0,
		.on_header_field = 0,
		.on_header_value = 0,
		.on_path = aws_on_path_cb,
		.on_url = 0,
		.on_fragment = 0,
		.on_query_string = 0,
		.on_body = 0,
		.on_headers_complete = 0,
		.on_message_complete = 0
	};

	http_parser_init(&conn->request_parser, HTTP_REQUEST);
	conn->request_parser.data = conn;

	size_t parsed = http_parser_execute(&conn->request_parser, &settings_on_path,
					    conn->recv_buffer, conn->recv_len);

	/* This parser version signals errors by stopping early. */
	if (parsed != conn->recv_len || !conn->have_path)
		return -1;

	if (connection_get_resource_type(conn) == RESOURCE_TYPE_NONE)
		return -1;

	/* No way out of the document root. */
	if (strstr(conn->request_path, "..") != NULL)
		return -1;

	int n = snprintf(conn->filename, sizeof(conn->filename), "%s%s",
			 AWS_DOCUMENT_ROOT, conn->request_path + 1);

	if (n < 0 || (size_t)n >= sizeof(conn->filename))
		return -1;

	dlog(LOG_DEBUG, "Request for %s\n", conn->filename);

	return 0;
}

/* Sends send_buffer[send_pos, send_len) without blocking. */
static enum io_result connection_send_data(struct connection *conn)
{
	while (conn->send_pos < conn->send_len) {
		ssize_t n = send(conn->sockfd, conn->send_buffer + conn->send_pos,
				 conn->send_len - conn->send_pos, MSG_NOSIGNAL);

		if (n > 0) {
			conn->send_pos += n;
			continue;
		}

		if (n < 0 && errno == EINTR)
			continue;

		if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK))
			return IO_AGAIN;

		return IO_ERROR;
	}

	return IO_DONE;
}

/* Zero-copy transfer of a static file, resumable after EAGAIN. */
enum connection_state connection_send_static(struct connection *conn)
{
	while (conn->file_pos < conn->file_size) {
		off_t offset = conn->file_pos;
		ssize_t n = sendfile(conn->sockfd, conn->fd, &offset,
				     conn->file_size - conn->file_pos);

		if (n > 0) {
			conn->file_pos = offset;
			continue;
		}

		if (n < 0 && errno == EINTR)
			continue;

		if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK))
			return STATE_SENDING_DATA;	/* resume on the next EPOLLOUT */

		return STATE_CONNECTION_CLOSED;		/* error, or the file shrank */
	}

	return STATE_DATA_SENT;
}

/*
 * Submits an asynchronous read of the next chunk. The socket is muted until
 * the eventfd signals completion, so the event loop keeps serving others.
 */
void connection_start_async_io(struct connection *conn)
{
	if (!conn->ctx && io_setup(1, &conn->ctx) < 0) {
		ERR("io_setup");
		conn->ctx = 0;
		conn->state = STATE_CONNECTION_CLOSED;
		return;
	}

	if (conn->eventfd < 0) {
		conn->eventfd = eventfd(0, EFD_NONBLOCK);
		if (conn->eventfd < 0 ||
		    w_epoll_add_ptr_in(epollfd, conn->eventfd, aio_tag(conn)) < 0) {
			ERR("eventfd");
			if (conn->eventfd >= 0)
				close(conn->eventfd);
			conn->eventfd = -1;
			conn->state = STATE_CONNECTION_CLOSED;
			return;
		}
	}

	size_t left = conn->file_size - conn->async_read_len;
	size_t chunk = left < sizeof(conn->send_buffer) ? left : sizeof(conn->send_buffer);

	io_prep_pread(&conn->iocb, conn->fd, conn->send_buffer, chunk,
		      conn->async_read_len);
	io_set_eventfd(&conn->iocb, conn->eventfd);
	conn->piocb[0] = &conn->iocb;

	if (io_submit(conn->ctx, 1, conn->piocb) != 1 ||
	    epoll_mute_ptr(conn->sockfd, conn) < 0) {
		ERR("io_submit");
		conn->state = STATE_CONNECTION_CLOSED;
		return;
	}

	conn->state = STATE_ASYNC_ONGOING;
}

/* Called when the eventfd fires: collect the read and send it. */
void connection_complete_async_io(struct connection *conn)
{
	struct io_event event;
	struct timespec no_wait = { 0, 0 };
	uint64_t completions;

	if (read(conn->eventfd, &completions, sizeof(completions)) < 0 &&
	    errno != EAGAIN)
		ERR("read eventfd");

	int ret = io_getevents(conn->ctx, 0, 1, &event, &no_wait);

	if (ret == 0)
		return;		/* spurious wake-up, the read is still in flight */

	if (ret < 0 || (long)event.res <= 0) {
		conn->state = STATE_CONNECTION_CLOSED;
		return;
	}

	conn->send_len = event.res;
	conn->send_pos = 0;
	conn->async_read_len += event.res;

	if (w_epoll_update_ptr_out(epollfd, conn->sockfd, conn) < 0) {
		conn->state = STATE_CONNECTION_CLOSED;
		return;
	}

	conn->state = STATE_SENDING_DATA;
}

/* Sends the chunk read asynchronously, then asks for the next one. */
int connection_send_dynamic(struct connection *conn)
{
	switch (connection_send_data(conn)) {
	case IO_AGAIN:
		return 0;
	case IO_ERROR:
		conn->state = STATE_CONNECTION_CLOSED;
		return -1;
	case IO_DONE:
		break;
	}

	if (conn->async_read_len >= conn->file_size)
		conn->state = STATE_DATA_SENT;
	else
		connection_start_async_io(conn);

	return 0;
}

void handle_input(struct connection *conn)
{
	if (conn->state != STATE_INITIAL && conn->state != STATE_RECEIVING_DATA)
		return;

	receive_data(conn);
	if (conn->state == STATE_CONNECTION_CLOSED)
		return;

	int full_buffer = conn->recv_len >= sizeof(conn->recv_buffer) - 1;

	if (!strstr(conn->recv_buffer, "\r\n\r\n") && !full_buffer)
		return;		/* incomplete request: wait for more data */

	conn->state = STATE_REQUEST_RECEIVED;

	if (!full_buffer && parse_header(conn) == 0 && connection_open_file(conn) == 0) {
		conn->state = STATE_SENDING_HEADER;
	} else {
		connection_prepare_send_404(conn);
		conn->state = STATE_SENDING_404;
	}

	if (w_epoll_update_ptr_out(epollfd, conn->sockfd, conn) < 0)
		conn->state = STATE_CONNECTION_CLOSED;
}

void handle_output(struct connection *conn)
{
	enum io_result r;

	while (1) {
		switch (conn->state) {
		case STATE_SENDING_404:
			r = connection_send_data(conn);
			if (r == IO_AGAIN)
				return;
			conn->state = (r == IO_DONE) ? STATE_404_SENT : STATE_CONNECTION_CLOSED;
			break;

		case STATE_SENDING_HEADER:
			r = connection_send_data(conn);
			if (r == IO_AGAIN)
				return;
			conn->state = (r == IO_DONE) ? STATE_HEADER_SENT : STATE_CONNECTION_CLOSED;
			break;

		case STATE_HEADER_SENT:
			if (conn->file_size == 0)
				conn->state = STATE_DATA_SENT;
			else if (conn->res_type == RESOURCE_TYPE_STATIC)
				conn->state = STATE_SENDING_DATA;
			else
				connection_start_async_io(conn);
			break;

		case STATE_SENDING_DATA:
			if (conn->res_type == RESOURCE_TYPE_STATIC) {
				conn->state = connection_send_static(conn);
				if (conn->state == STATE_SENDING_DATA)
					return;
			} else {
				connection_send_dynamic(conn);
				if (conn->state == STATE_SENDING_DATA)
					return;
			}
			break;

		case STATE_404_SENT:
		case STATE_DATA_SENT:
			/* "Connection: close": the response is complete */
			conn->state = STATE_CONNECTION_CLOSED;
			return;

		default:
			/* STATE_ASYNC_ONGOING waits for the eventfd; CLOSED is handled by the caller */
			return;
		}
	}
}

void handle_client(uint32_t event, struct connection *conn)
{
	if (event & (EPOLLERR | EPOLLHUP))
		conn->state = STATE_CONNECTION_CLOSED;
	else if (event & EPOLLIN)
		handle_input(conn);
	else if (event & EPOLLOUT)
		handle_output(conn);

	/* Last use of 'conn' in this event. */
	if (conn->state == STATE_CONNECTION_CLOSED)
		connection_remove(conn);
}

static void handle_aio_event(struct connection *conn)
{
	if (conn->state == STATE_ASYNC_ONGOING)
		connection_complete_async_io(conn);

	if (conn->state == STATE_CONNECTION_CLOSED)
		connection_remove(conn);
}

int main(void)
{
	/* A client that disconnects mid-transfer must not kill the server. */
	signal(SIGPIPE, SIG_IGN);

	epollfd = w_epoll_create();
	DIE(epollfd < 0, "create epoll failed\n");

	listenfd = tcp_create_listener(AWS_LISTEN_PORT, AWS_LISTEN_BACKLOG);
	DIE(listenfd < 0, "tcp_create_listener failed\n");

	/* The listener is the only entry with a NULL pointer. */
	int ret = w_epoll_add_ptr_in(epollfd, listenfd, NULL);

	DIE(ret < 0, "w_epoll_add_ptr_in failed\n");

	dlog(LOG_DEBUG, "Server waiting for connections on port %d\n", AWS_LISTEN_PORT);

	while (1) {
		struct epoll_event rev;

		ret = w_epoll_wait_infinite(epollfd, &rev);
		if (ret < 0 && errno == EINTR)
			continue;
		DIE(ret < 0, "w_epoll_wait_infinite failed\n");

		if (rev.data.ptr == NULL) {
			if (rev.events & EPOLLIN)
				handle_new_connection();
		} else if ((uintptr_t)rev.data.ptr & AIO_TAG) {
			handle_aio_event((struct connection *)((uintptr_t)rev.data.ptr & ~AIO_TAG));
		} else {
			handle_client(rev.events, rev.data.ptr);
		}
	}

	return 0;
}
