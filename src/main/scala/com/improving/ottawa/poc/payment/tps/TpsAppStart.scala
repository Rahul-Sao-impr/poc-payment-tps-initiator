package com.improving.ottawa.poc.payment.tps

import akka.actor.typed.ActorSystem
import akka.actor.typed.scaladsl.Behaviors
import akka.http.scaladsl.Http
import akka.stream.Materializer
import akka.stream.SystemMaterializer
import io.circe.Encoder

import scala.concurrent.ExecutionContext
import scala.io.StdIn

object TpsAppStart {

  case class ApiResponse(index: Int, url: String, status: Int, body: String)
  def main(args: Array[String]): Unit = {

    implicit val system: ActorSystem[Nothing] = ActorSystem(Behaviors.empty, "TransactionSystem")
    implicit val ec: ExecutionContext = system.executionContext
    implicit val mat: Materializer = SystemMaterializer(system).materializer
    implicit
    val apiResponseEncoder: Encoder[ApiResponse] = Encoder.forProduct4(
      "index", "url", "status", "body"
    )(r => (r.index, r.url, r.status, r.body))

    val broker = new TpsBroker()
    val routeProvider = new Route {}

    Http().newServerAt("localhost", 8000).bind(routeProvider.route(broker))
    println(s"Server online at http://localhost:8080/\nPress RETURN to stop...")
    StdIn.readLine()

  }
}
