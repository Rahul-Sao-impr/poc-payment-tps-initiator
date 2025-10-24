package com.improving.ottawa.poc.payment.tps

import akka.Done
import akka.actor.Cancellable
import akka.actor.typed.ActorSystem
import akka.http.scaladsl.Http
import akka.http.scaladsl.model.ContentTypes
import akka.http.scaladsl.model.HttpEntity
import akka.http.scaladsl.model.HttpMethods
import akka.http.scaladsl.model.HttpRequest
import akka.http.scaladsl.unmarshalling.Unmarshal
import akka.stream.Materializer
import akka.stream.scaladsl.Keep
import akka.stream.scaladsl.Sink
import akka.stream.scaladsl.Source
import com.improving.ottawa.poc.payment.tps.TpsAppStart.ApiResponse
import com.improving.ottawa.poc.payment.tps.repository.GeneralLedgerAccount
import com.improving.ottawa.poc.payment.tps.repository.RtrAccount
import org.slf4j.LoggerFactory

import java.util.UUID
import scala.concurrent.ExecutionContext
import scala.concurrent.Future
import scala.concurrent.duration.DurationDouble
import scala.util.Random

class TpsBroker(implicit ec: ExecutionContext, mat: Materializer, system: ActorSystem[_]) {

  val logger = LoggerFactory.getLogger(getClass)

  val glAccounts = GeneralLedgerAccount.accounts()
  val rtrAccounts = RtrAccount.accounts()

  val rtrHostUrl = "http://localhost:9000"
  val initiateTransactionUrl = s"$rtrHostUrl/bank/internal/channel/rtr"
  HttpRequest(
    uri = initiateTransactionUrl,
    method = HttpMethods.POST,
    entity = createHttpEntity(randomAccountPair(glAccounts), randomAccountPair(rtrAccounts))
  )

  def singleParallelStream(n: Int): Future[Seq[ApiResponse]] = {

    Source(1 to n)
      .mapAsyncUnordered(parallelism = n) { i =>

        invokeHttp(createHttpRequest()).flatMap { resp =>
          Unmarshal(resp.entity).to[String].map { body =>
            ApiResponse(i, initiateTransactionUrl, resp.status.intValue(), body)
          }
        }
      }
      .runWith(Sink.seq)
  }

  def repeatedParallelStream(n: Int): Cancellable = {

    val (cancellable, _) =
      Source
        .tick(0.seconds, (1000.0 / n).millis, ())
        .zipWithIndex
        .mapAsyncUnordered(parallelism = n) { case (_, i) =>

          invokeHttp(createHttpRequest()).flatMap { resp =>
            Unmarshal(resp.entity).to[String].map { body =>
              ApiResponse(i.toInt, initiateTransactionUrl, resp.status.intValue(), body)
            }
          }
        }
        .toMat(Sink.ignore)(Keep.both)
        .run
    cancellable
  }

  def setup(): Future[Done] = {
    createGeneralLedgerAccount(glAccounts)
      .flatMap(_ => fundGeneralLedgerAccount(glAccounts))
      .flatMap(_ => createRtrAccount(rtrAccounts))
      .flatMap(_ => fundRtrAccount(rtrAccounts))
      .map(_ => Done)
  }

  private def createGeneralLedgerAccount(accountIds: Seq[String]): Future[Done] = {
    Future.sequence(
      accountIds.map(id =>
        invokeHttp(createGLAccountRequest(id))
          .recover(ex =>
            logger.error("Exception while creating GL accounts", ex)
          )
      )
    ).map(_ => Done)
  }

  private def fundGeneralLedgerAccount(accountIds: Seq[String]): Future[Done] = {
    Future.sequence(
      accountIds.map(id =>
        invokeHttp(fundGLAccountRequest(id))
          .recover(ex =>
            logger.error("Exception while funding GL accounts", ex)
          )
      )
    ).map(_ => Done)
  }

  private def createGLAccountRequest(accountId: String) = {
    HttpRequest(
      uri = s"$rtrHostUrl/bank/internal/accounts/$accountId/create",
      method = HttpMethods.POST,
    )
  }

  private def fundGLAccountRequest(accountId: String) = {
    HttpRequest(
      uri = s"$rtrHostUrl/bank/internal/accounts/$accountId/deposit",
      method = HttpMethods.POST,
      entity = HttpEntity(ContentTypes.`application/json`,
        s"""{
           |  "amount": "10000",
           |  "transactionId": ${UUID.randomUUID().toString},
           |  "memo": "initial deposit"
           |}""".stripMargin
      )
    )
  }

  private def createRtrAccount(accountIds: Seq[String]): Future[Done] = {
    Future.sequence(
      accountIds.map(id =>
        invokeHttp(createRtrAccountRequest(id))
          .recover(ex =>
            logger.error("Exception while creating GL accounts", ex)
          )
      )
    ).map(_ => Done)
  }

  private def createRtrAccountRequest(fiName: String) = {
    HttpRequest(
      uri = s"$rtrHostUrl/rtr-exchange/portal/account/$fiName",
      method = HttpMethods.POST,
    )
  }

  private def fundRtrAccountRequest(fiName: String, amount: String) = {
    HttpRequest(
      uri = s"$rtrHostUrl/rtr-exchange/portal/account/$fiName/fund/$amount",
      method = HttpMethods.PUT,
    )
  }

  private def fundRtrAccount(accountIds: Seq[String]): Future[Done] = {
    Future.sequence(
      accountIds.map(id =>
        invokeHttp(fundRtrAccountRequest(id, "1000000"))
          .recover(ex =>
            logger.error("Exception while funding RTR accounts", ex)
          )
      )
    ).map(_ => Done)
  }

  private def randomAccountPair(accountIds: Seq[String]): (String, String) = {
    val pair = Random.shuffle(accountIds).take(2)
    (pair(0), pair(1))
  }

  private def createHttpEntity(glAccountsPair: (String, String), rtrAccountsPair: (String, String)) =
    HttpEntity(ContentTypes.`application/json`,
      s"""{"senderBankTransitId": "111",
         |  "recipientName": "John Doe",
         |  "amount": ${Random.between(0, 100)},
         |  "senderBankId": "${rtrAccountsPair._1}",
         |  "senderAccount": "${glAccountsPair._1}",
         |  "recipientBankTransitId": "222",
         |  "recipientBankId": "${rtrAccountsPair._2}",
         |  "comments": "test comment",
         |  "recipientAccount": "${glAccountsPair._2}",
         |  "senderName": "Jane Doe"}""".stripMargin
    )

  private def createHttpRequest(): HttpRequest = HttpRequest(
    uri = initiateTransactionUrl,
    method = HttpMethods.POST,
    entity = createHttpEntity(randomAccountPair(glAccounts), randomAccountPair(rtrAccounts))
  )


  private def invokeHttp(request: HttpRequest)= Http(system).singleRequest(request)


}
