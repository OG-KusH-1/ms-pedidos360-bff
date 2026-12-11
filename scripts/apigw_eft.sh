#!/usr/bin/env bash
# =====================================================================
# Pedidos360 - Ajustes del API Gateway (HTTP API) para el Examen Final
# Ejecutar en AWS CloudShell (us-east-1). Idempotente: se puede repetir.
#  1) Publica el frontend (nginx :80 en la EC2) por HTTPS:  GET /  y  GET /{proxy+}
#  2) Exige el autorizador JWT de Entra ID en /api/admin/{proxy+}
#  3) Agrega el origen del front en la nube a CORS
# =====================================================================
set -euo pipefail
API=c77751dk3i
AUTH=p8lgz4                     # AzureAuthorizer (JWT, issuer del tenant Entra ID)
EC2=100.58.58.36                # Elastic IP de la EC2
REGION=us-east-1
export AWS_DEFAULT_REGION=$REGION
FRONT_ORIGIN="https://${API}.execute-api.${REGION}.amazonaws.com"

route_id() { aws apigatewayv2 get-routes --api-id $API --query "Items[?RouteKey=='$1'].RouteId | [0]" --output text; }
integ_for() { aws apigatewayv2 get-integrations --api-id $API --query "Items[?IntegrationUri=='$1'].IntegrationId | [0]" --output text; }

ensure_integration() {  # $1 = URI destino
  local id; id=$(integ_for "$1")
  if [ "$id" = "None" ] || [ -z "$id" ]; then
    id=$(aws apigatewayv2 create-integration --api-id $API --integration-type HTTP_PROXY \
          --integration-method GET --integration-uri "$1" --payload-format-version 1.0 \
          --query IntegrationId --output text)
  fi
  echo "$id"
}

ensure_route() {        # $1 = RouteKey, $2 = IntegrationId (sin autorizador)
  local rid; rid=$(route_id "$1")
  if [ "$rid" = "None" ] || [ -z "$rid" ]; then
    aws apigatewayv2 create-route --api-id $API --route-key "$1" --target "integrations/$2" --authorization-type NONE >/dev/null
    echo "Ruta creada: $1"
  else
    aws apigatewayv2 update-route --api-id $API --route-id "$rid" --target "integrations/$2" --authorization-type NONE >/dev/null
    echo "Ruta actualizada: $1"
  fi
}

echo "== 1) Frontend por HTTPS a través del Gateway"
I_ROOT=$(ensure_integration "http://${EC2}/")
I_PROXY=$(ensure_integration "http://${EC2}/{proxy}")
ensure_route "GET /" "$I_ROOT"
ensure_route "GET /{proxy+}" "$I_PROXY"

echo "== 2) JWT obligatorio en la administración (RabbitMQ / Kafka)"
for key in "ANY /api/admin/{proxy+}"; do
  rid=$(route_id "$key")
  if [ "$rid" != "None" ] && [ -n "$rid" ]; then
    aws apigatewayv2 update-route --api-id $API --route-id "$rid" --authorization-type JWT --authorizer-id $AUTH >/dev/null
    echo "Autorizador JWT aplicado a: $key"
  else
    echo "ADVERTENCIA: no existe la ruta $key"
  fi
done

echo "== 3) CORS: agregar origen del front en la nube"
aws apigatewayv2 update-api --api-id $API --cors-configuration \
  "AllowOrigins=http://localhost:4200,${FRONT_ORIGIN},AllowMethods=GET,POST,PUT,PATCH,DELETE,OPTIONS,AllowHeaders=authorization,content-type,accept,x-client-app,AllowCredentials=true,MaxAge=3600" >/dev/null
echo "CORS actualizado."

echo "== Rutas actuales"
aws apigatewayv2 get-routes --api-id $API --query "Items[].[RouteKey,AuthorizationType]" --output table
echo "Listo. Stage \$default con auto-deploy: los cambios ya están publicados."
