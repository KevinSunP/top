package org.apache.spark.shuffle.top

import java.io.{DataInputStream, EOFException, File, FileInputStream, RandomAccessFile}
import java.net.{InetSocketAddress, URL}
import java.nio.{ByteBuffer, ByteOrder}
import java.util.concurrent.Executors
import com.sun.net.httpserver.{HttpExchange, HttpHandler, HttpServer}
import org.apache.spark.{SparkEnv, TaskContext}

object MapperInput {
  def bytes(a: Array[Int]): Array[Byte] = {
    val b = ByteBuffer.allocate(a.length * 4).order(ByteOrder.LITTLE_ENDIAN)
    b.asIntBuffer.put(a)
    b.array()
  }

  def serve(file: File): HttpServer = {
    val server = HttpServer.create(new InetSocketAddress(0), 64)
    server.createContext("/input", new HttpHandler {
      override def handle(exchange: HttpExchange): Unit = try {
        val range = Option(exchange.getRequestURI.getQuery).getOrElse("").split(",")
        if (range.length != 2 || !range.forall(_.matches("[0-9]{1,18}"))) {
          exchange.sendResponseHeaders(400, -1)
          return
        }
        val start = range(0).toLong
        val end = range(1).toLong
        if (end <= start || end > file.length()) {
          exchange.sendResponseHeaders(416, -1)
          return
        }
        val input = new RandomAccessFile(file, "r")
        try {
          input.seek(start)
          exchange.sendResponseHeaders(200, end - start)
          val buffer = new Array[Byte](256 * 1024)
          var remaining = end - start
          while (remaining > 0) {
            val n = input.read(buffer, 0, math.min(remaining, buffer.length).toInt)
            if (n < 0) throw new EOFException
            exchange.getResponseBody.write(buffer, 0, n)
            remaining -= n
          }
        } finally input.close()
      } finally exchange.close()
    })
    server.setExecutor(Executors.newCachedThreadPool())
    server.start()
    server
  }

  def chunks(host: String, port: Int, file: File, start: Long, end: Long): Iterator[Array[Int]] = {
    if (end == start) return Iterator(Array.empty[Int])
    val input = if (SparkEnv.get.blockManager.blockManagerId.host == host) {
      val local = new FileInputStream(file)
      local.getChannel.position(start)
      new DataInputStream(local)
    } else {
      new DataInputStream(new URL("http", host, port, s"/input?$start,$end").openStream())
    }
    TaskContext.get().addTaskCompletionListener[Unit](_ => input.close())
    new Iterator[Array[Int]] {
      private var remaining = end - start
      def hasNext: Boolean = remaining > 0
      def next(): Array[Int] = {
        if (!hasNext) throw new NoSuchElementException
        val bytes = new Array[Byte](math.min(256 * 1024L, remaining).toInt)
        input.readFully(bytes)
        remaining -= bytes.length
        if (remaining == 0) input.close()
        val ints = new Array[Int](bytes.length / 4)
        ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN).asIntBuffer.get(ints)
        ints
      }
    }
  }
}
