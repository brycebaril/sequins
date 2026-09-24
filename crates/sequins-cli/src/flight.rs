//! Minimal Arrow Flight SQL query endpoint for `sequins serve`.
//!
//! Speaks exactly the protocol `sequins_client::RemoteClient` uses, so every
//! `--target http://…` command (and `sequins mcp`) can query a running local
//! server:
//!
//! - SeQL: `GetFlightInfo(CommandStatementSubstraitPlan)` → ticket → `DoGet`
//! - SQL:  `GetFlightInfo(CommandStatementQuery)` → ticket → `DoGet`
//!
//! Tickets are self-describing (they carry the plan or SQL text), so the server
//! keeps no per-query state. Catalog discovery, prepared statements, and writes
//! are left to the trait's default `Unimplemented` responses.

use arrow_flight::flight_service_server::FlightServiceServer;
use arrow_flight::sql::server::FlightSqlService;
use arrow_flight::sql::{
    Any, CommandStatementQuery, CommandStatementSubstraitPlan, ProstMessageExt, SqlInfo,
    TicketStatementQuery,
};
use arrow_flight::{FlightDescriptor, FlightEndpoint, FlightInfo, Ticket};
use futures::StreamExt;
use prost::Message;
use sequins_traits::{QueryExec, SeqlStream};
use std::sync::Arc;
use tonic::{Request, Response, Status};

/// `Any` type URL wrapping raw Substrait plan bytes inside a ticket.
///
/// The Flight SQL dispatcher decodes every ticket as an `Any`, so the plan is
/// wrapped rather than sent bare; unknown type URLs route to `do_get_fallback`.
const SUBSTRAIT_TICKET_TYPE_URL: &str = "type.sequins.dev/sequins.SubstraitPlanTicket";

pub struct SequinsFlightSqlService {
    query_exec: Arc<dyn QueryExec>,
}

impl SequinsFlightSqlService {
    pub fn new(query_exec: Arc<dyn QueryExec>) -> Self {
        Self { query_exec }
    }

    pub fn into_server(self) -> FlightServiceServer<Self> {
        FlightServiceServer::new(self).max_encoding_message_size(64 * 1024 * 1024)
    }
}

fn flight_info_with_ticket(ticket: Vec<u8>) -> Response<FlightInfo> {
    Response::new(FlightInfo {
        endpoint: vec![FlightEndpoint {
            ticket: Some(Ticket {
                ticket: ticket.into(),
            }),
            ..Default::default()
        }],
        ..Default::default()
    })
}

type DoGetStream =
    <SequinsFlightSqlService as arrow_flight::flight_service_server::FlightService>::DoGetStream;

fn into_do_get_response(stream: SeqlStream) -> Response<DoGetStream> {
    let mapped = stream.map(|frame| frame.map_err(|e| Status::internal(e.to_string())));
    Response::new(Box::pin(mapped))
}

#[tonic::async_trait]
impl FlightSqlService for SequinsFlightSqlService {
    type FlightService = Self;

    async fn get_flight_info_substrait_plan(
        &self,
        cmd: CommandStatementSubstraitPlan,
        _request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let plan = cmd
            .plan
            .ok_or_else(|| Status::invalid_argument("missing Substrait plan"))?
            .plan;
        let ticket = Any {
            type_url: SUBSTRAIT_TICKET_TYPE_URL.to_string(),
            value: plan,
        };
        Ok(flight_info_with_ticket(ticket.encode_to_vec()))
    }

    async fn do_get_fallback(
        &self,
        _request: Request<Ticket>,
        message: Any,
    ) -> Result<Response<DoGetStream>, Status> {
        if message.type_url != SUBSTRAIT_TICKET_TYPE_URL {
            return Err(Status::unimplemented(format!(
                "unsupported ticket type: {}",
                message.type_url
            )));
        }
        let stream = self
            .query_exec
            .execute(message.value.to_vec())
            .await
            .map_err(|e| Status::internal(e.to_string()))?;
        Ok(into_do_get_response(stream))
    }

    async fn get_flight_info_statement(
        &self,
        query: CommandStatementQuery,
        _request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let ticket = TicketStatementQuery {
            statement_handle: query.query.into_bytes().into(),
        };
        Ok(flight_info_with_ticket(ticket.as_any().encode_to_vec()))
    }

    async fn do_get_statement(
        &self,
        ticket: TicketStatementQuery,
        _request: Request<Ticket>,
    ) -> Result<Response<DoGetStream>, Status> {
        let sql = String::from_utf8(ticket.statement_handle.to_vec())
            .map_err(|_| Status::invalid_argument("SQL statement is not valid UTF-8"))?;
        let stream = self
            .query_exec
            .execute_sql(sql)
            .await
            .map_err(|e| Status::internal(e.to_string()))?;
        Ok(into_do_get_response(stream))
    }

    async fn register_sql_info(&self, _id: i32, _result: &SqlInfo) {}
}
