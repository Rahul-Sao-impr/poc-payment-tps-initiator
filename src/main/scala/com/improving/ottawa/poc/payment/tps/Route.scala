package com.improving.ottawa.poc.payment.tps

import akka.actor.typed.ActorSystem
import akka.http.scaladsl.model.ContentTypes
import akka.http.scaladsl.model.HttpEntity
import akka.http.scaladsl.model.StatusCodes
import akka.http.scaladsl.server.Directives
import akka.http.scaladsl.server.Directives.complete
import akka.http.scaladsl.server.Directives.concat
import akka.http.scaladsl.server.Directives.onComplete
import akka.http.scaladsl.server.Directives.parameter
import akka.http.scaladsl.server.Directives.path
import akka.http.scaladsl.server.Directives._
import akka.stream.Materializer
import cats.implicits.catsSyntaxIndex
import com.improving.ottawa.poc.payment.tps.TpsAppStart.ApiResponse
import io.circe.Encoder
import io.circe.syntax.EncoderOps

import scala.concurrent.ExecutionContext
import scala.concurrent.Future
import scala.util.Failure
import scala.util.Success

trait Route {

  def route(
    broker: TpsBroker
  )(
    implicit system: ActorSystem[Nothing], ec: ExecutionContext, mat: Materializer, encoder: Encoder[ApiResponse]
  ) = {
    val route = {
      concat(
        path("single-batch") {
          Directives.get {
            parameter("n".as[Int]) { n =>
              val resultF: Future[Seq[ApiResponse]] = broker.singleParallelStream(n)

              onComplete(resultF) {
                case Success(responses) =>
                  complete(HttpEntity(ContentTypes.`application/json`, responses.asJson.spaces2))
                case Failure(ex) =>
                  complete(StatusCodes.InternalServerError, s"Error: ${ex.getMessage}")
              }
            }
          }
        },

        path("repeated") {
          Directives.get {
            parameter("n".as[Int]) { n =>
              broker.repeatedParallelStream(n)
              complete(s"Started repeated stream at ~$n requests/sec")
            }
          }
        },
        path("setup") {
          Directives.get {
            onComplete(broker.setup()) {
              case Failure(exception) => complete(s"Initial setup failed: $exception")
              case Success(value) => complete(s"Initial setup completed successfully : $value")
            }
          }
        },

      )
    }
    route
  }
}
