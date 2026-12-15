const MQTT_CONFIG = {
    broker: "wss://broker.emqx.io:8084/mqtt",
    usuario: "",
    contrasena: "",
    clientId: "monitor_web_" +
        Math.random().toString(16).substring(2, 10)
};


// DISPOSITIVOS REGISTRADOS

const DISPOSITIVOS = [
    "esp32-1",
    "esp32-2"
];


// TOPICOS GENERALES

const TOPICO_BASE = "monitor";


// CONFIGURACION DE LA PAGINA

const MAX_REGISTROS = 50;
const TIEMPO_DESCONEXION = 30000;


/* ==================================================
   2. VARIABLES GENERALES
================================================== */

let clienteMQTT = null;
let conectado = false;
let dispositivoActual = "esp32-1";

let dispositivos = {};
let historialAlarmas = [];
let estadoAnterior = {};

let frecuenciaActual = 5;
let estadoLED1 = false;
let estadoLED2 = false;


/* ==================================================
   3. INICIALIZACION
================================================== */

document.addEventListener("DOMContentLoaded", () => {

    document.getElementById("btnConexion")
        .addEventListener("click", controlarConexion);

    document.getElementById("dispositivoSeleccionado")
        .addEventListener("change", cambiarDispositivo);

    document.getElementById("btnFrecuencia")
        .addEventListener("click", cambiarFrecuencia);

    document.getElementById("btnLED1")
        .addEventListener("click", () => controlarLED(1));

    document.getElementById("btnLED2")
        .addEventListener("click", () => controlarLED(2));

    document.getElementById("btnLimpiarRegistro")
        .addEventListener("click", limpiarRegistro);

    actualizarInterfazConexion();
    actualizarInterfazDispositivo();
    actualizarListaDispositivos();

    registrarMensaje("Sistema iniciado correctamente.");

    setInterval(comprobarDispositivos, 5000);

    // ACTIVIDAD 3:
    // Actualizar el contador visual cada segundo.
    setInterval(actualizarContadorUptime, 1000);

    conectarMQTT();

});


/* ==================================================
   4. GENERACION DE TOPICOS
================================================== */

function obtenerTopico(dispositivo, tipo) {

    return `${TOPICO_BASE}/${dispositivo}/${tipo}`;

}


function obtenerTopicoComando(dispositivo, comando) {

    return `${TOPICO_BASE}/${dispositivo}/comando/${comando}`;

}


/* ==================================================
   5. CONEXION MQTT
================================================== */

function controlarConexion() {

    if (conectado) {
        desconectarMQTT();
    } else {
        conectarMQTT();
    }

}


function conectarMQTT() {

    if (typeof mqtt === "undefined") {

        registrarMensaje("ERROR: Biblioteca MQTT no disponible.");
        return;

    }

    if (clienteMQTT) {

        registrarMensaje("Ya existe un intento de conexión.");
        return;

    }

    registrarMensaje("Conectando con EMQX...");

    try {

        clienteMQTT = mqtt.connect(
            MQTT_CONFIG.broker,
            {

                clientId: MQTT_CONFIG.clientId,

                username: MQTT_CONFIG.usuario || undefined,

                password: MQTT_CONFIG.contrasena || undefined,

                clean: true,

                connectTimeout: 15000,

                reconnectPeriod: 5000,

                keepalive: 60

            }
        );


        clienteMQTT.on("connect", () => {

            conectado = true;

            actualizarInterfazConexion();

            registrarMensaje("CONEXION MQTT ESTABLECIDA CON EMQX.");

            suscribirTopicos();

        });


        clienteMQTT.on("reconnect", () => {

            registrarMensaje("Intentando reconectar con EMQX...");

        });


        clienteMQTT.on("close", () => {

            conectado = false;

            actualizarInterfazConexion();

            registrarMensaje("Conexión MQTT cerrada.");

        });


        clienteMQTT.on("offline", () => {

            conectado = false;

            actualizarInterfazConexion();

            registrarMensaje("Cliente MQTT fuera de línea.");

        });


        clienteMQTT.on("error", (error) => {

            registrarMensaje("ERROR MQTT: " + error.message);

        });


        clienteMQTT.on("message", (topic, message) => {

            procesarMensaje(topic, message.toString());

        });


    } catch (error) {

        clienteMQTT = null;

        registrarMensaje("Error de conexión: " + error.message);

    }

}


/* ==================================================
   6. DESCONEXION MQTT
================================================== */

function desconectarMQTT() {

    if (clienteMQTT) {

        const cliente = clienteMQTT;

        clienteMQTT = null;

        cliente.end(true);

    }

    conectado = false;

    actualizarInterfazConexion();

    registrarMensaje("Desconectado del broker EMQX.");

}


/* ==================================================
   7. SUSCRIPCION A TOPICOS
================================================== */

function suscribirTopicos() {

    if (!conectado || !clienteMQTT) return;

    clienteMQTT.subscribe(
        TOPICO_BASE + "/+/#",
        { qos: 0 },
        (error) => {

            if (error) {

                registrarMensaje("Error al suscribirse a los tópicos.");

            } else {

                registrarMensaje("Suscripción general completada.");

            }

        }
    );

}


/* ==================================================
   8. PROCESAMIENTO DE MENSAJES
================================================== */

function procesarMensaje(topic, mensaje) {

    let datos;

    try {

        datos = JSON.parse(mensaje);

    } catch (error) {

        datos = mensaje;

    }

    registrarMensaje(topic + " → " + mensaje);

    const partes = topic.split("/");

    if (partes.length < 3 || partes[0] !== TOPICO_BASE) {
        return;
    }

    const dispositivo = partes[1];

    const tipo = partes.slice(2).join("/");

    registrarActividadDispositivo(dispositivo);


    switch (tipo) {

        case "telemetria":

            procesarTelemetria(dispositivo, datos);

            break;


        case "estado":

            actualizarEstadoAmbiental(datos, dispositivo);

            break;


        case "uptime":

            procesarUptime(dispositivo, datos);

            break;


        case "ip":

            procesarIP(dispositivo, datos);

            break;


        case "respuesta":

            procesarConfirmacion(datos);

            break;


        default:

            if (tipo.startsWith("comando/")) {

                registrarMensaje("Mensaje recibido en tópico de comando.");

            }

            break;

    }

}


/* ==================================================
   9. REGISTRO DE DISPOSITIVOS
================================================== */

function registrarActividadDispositivo(id) {

    if (!dispositivos[id]) {

        dispositivos[id] = {};

    }

    dispositivos[id].ultimaConexion = Date.now();

    dispositivos[id].conectado = true;

    actualizarListaDispositivos();

    if (id === dispositivoActual) {

        document.getElementById("estadoDispositivo")
            .textContent = "Conectado";

    }

}


/* ==================================================
   10. ACTIVIDAD 8
   SUPERVISION DE DISPOSITIVOS
================================================== */

function procesarEstadoDispositivo(id, datos) {

    let estado = typeof datos === "object"
        ? datos.estado
        : datos;

    if (estado === undefined) return;

    const conectadoESP =
        estado === true ||
        String(estado).toUpperCase() === "ONLINE" ||
        String(estado).toUpperCase() === "CONECTADO";

    dispositivos[id].conectado = conectadoESP;

    actualizarListaDispositivos();

}


function comprobarDispositivos() {

    const ahora = Date.now();

    Object.keys(dispositivos).forEach(id => {

        const ultima = dispositivos[id].ultimaConexion || 0;

        if (ahora - ultima > TIEMPO_DESCONEXION) {

            dispositivos[id].conectado = false;

        }

    });

    actualizarListaDispositivos();

    actualizarInterfazDispositivo();

}


function actualizarListaDispositivos() {

    const elemento = document.getElementById("listaDispositivos");

    elemento.replaceChildren();

    DISPOSITIVOS.forEach(id => {

        const fila = document.createElement("p");

        const activo = dispositivos[id]?.conectado === true;

        fila.textContent =
            id + ": " + (activo ? "CONECTADO" : "SIN CONEXIÓN");

        elemento.appendChild(fila);

    });

}


/* ==================================================
   11. SELECCION DE DISPOSITIVO
================================================== */

function cambiarDispositivo(evento) {

    dispositivoActual = evento.target.value;

    actualizarInterfazDispositivo();

}


function actualizarInterfazDispositivo() {

    const todos = dispositivoActual === "todos";

    const datos = dispositivos[dispositivoActual] || {};

    const activo = !todos && datos.conectado === true;

    document.getElementById("estadoDispositivo")
        .textContent = todos
            ? "Visualizando todos"
            : activo
                ? "Conectado"
                : "Sin conexión";

    document.getElementById("ultimaActualizacion")
        .textContent = todos
            ? "--"
            : datos.ultimaConexion
                ? new Date(datos.ultimaConexion).toLocaleTimeString()
                : "--";

    const informacion = todos ? {} : (datos.telemetria || {});

    mostrarSensores(informacion);

    // ACTIVIDAD 3: MOSTRAR UPTIME ACTUALIZADO

    if (!todos && datos.uptime !== undefined) {

        actualizarUptime(obtenerUptimeActual(datos));

    } else {

        document.getElementById("uptime").textContent = "--:--:--";

    }

    // ACTIVIDAD 4: MOSTRAR IP

    document.getElementById("direccionIP").textContent =
        !todos && datos.ip
            ? datos.ip
            : "Sin información";

    estadoLED1 = todos ? false : Boolean(datos.led1);

    estadoLED2 = todos ? false : Boolean(datos.led2);

    actualizarInterfazLED();

    document.getElementById("btnLED1").disabled =
        !activo || todos;

    document.getElementById("btnLED2").disabled =
        !activo || todos;

}


/* ==================================================
   12. RECEPCION DE SENSORES
================================================== */

function procesarTelemetria(id, datos) {

    if (!datos || typeof datos !== "object") return;

    if (!dispositivos[id]) {

        dispositivos[id] = {};

    }

    dispositivos[id].telemetria = datos;

    if (id === dispositivoActual) {

        mostrarSensores(datos);

    }

    if (datos.estado !== undefined) {

        actualizarEstadoAmbiental(datos.estado, id);

    }

    if (datos.uptime !== undefined) {

        procesarUptime(id, datos.uptime);

    }

    if (datos.ip !== undefined) {

        procesarIP(id, datos.ip);

    }

    if (datos.led1 !== undefined) {

        actualizarEstadoLED(id, 1, datos.led1);

    }

    if (datos.led2 !== undefined) {

        actualizarEstadoLED(id, 2, datos.led2);

    }

    if (datos.buzzer !== undefined && id === dispositivoActual) {

        actualizarBuzzer(datos.buzzer);

    }

    registrarActividadDispositivo(id);

}


function mostrarSensores(datos) {

    const temperatura = datos.temperatura;

    const humedad = datos.humedad;

    const presion = datos.presion;

    document.getElementById("temperatura").textContent =
        temperatura !== undefined
            ? Number(temperatura).toFixed(1) + " °C"
            : "-- °C";

    document.getElementById("humedad").textContent =
        humedad !== undefined
            ? Number(humedad).toFixed(1) + " %"
            : "-- %";

    document.getElementById("presion").textContent =
        presion !== undefined
            ? Number(presion).toFixed(1) + " hPa"
            : "-- hPa";

}


/* ==================================================
   13. ACTIVIDAD 1
   FRECUENCIA DE PUBLICACION
================================================== */

function cambiarFrecuencia() {

    if (!conectado) {

        registrarMensaje("Conecta MQTT antes de cambiar la frecuencia.");

        return;

    }

    if (dispositivoActual === "todos") {

        registrarMensaje(
            "Selecciona un ESP32 para modificar su frecuencia."
        );

        return;

    }

    const valor = Number(
        document.getElementById("frecuencia").value
    );

    publicar(
        obtenerTopicoComando(dispositivoActual, "frecuencia"),
        { frecuencia: valor }
    );

    frecuenciaActual = valor;

    document.getElementById("frecuenciaActual")
        .textContent = valor + " segundos";

    registrarMensaje(
        "Solicitud de frecuencia enviada: " + valor + " segundos."
    );

}


/* ==================================================
   14. ACTIVIDAD 2
   ESTADOS AMBIENTALES
================================================== */

function actualizarEstadoAmbiental(datos, id) {

    let estado = typeof datos === "object"
        ? datos.estado
        : datos;

    if (!estado) return;

    estado = String(estado).toUpperCase();

    if (id !== dispositivoActual) return;

    const elemento = document.getElementById("estadoAmbiental");

    elemento.className = "estado";

    if (estado === "NORMAL") {

        elemento.classList.add("estado-normal");

        document.getElementById("descripcionEstado")
            .textContent = "Condiciones ambientales normales.";

    } else if (estado === "ADVERTENCIA") {

        elemento.classList.add("estado-advertencia");

        document.getElementById("descripcionEstado")
            .textContent = "Se detectaron condiciones de advertencia.";

    } else if (estado === "ALARMA") {

        elemento.classList.add("estado-alarma");

        document.getElementById("descripcionEstado")
            .textContent = "¡Alarma ambiental detectada!";

    } else {

        return;

    }

    elemento.textContent = estado;

    if (estado === "ALARMA" && estadoAnterior[id] !== "ALARMA") {

        registrarAlarma(id, "Alarma ambiental detectada.");

    }

    estadoAnterior[id] = estado;

}


/* ==================================================
   15. ACTIVIDAD 3
   TIEMPO DE FUNCIONAMIENTO
================================================== */

function procesarUptime(id, datos) {

    let segundos = typeof datos === "object"
        ? datos.uptime
        : datos;

    if (segundos === undefined || segundos === null) return;

    segundos = Number(segundos);

    if (!Number.isFinite(segundos) || segundos < 0) return;

    if (!dispositivos[id]) {

        dispositivos[id] = {};

    }

    // Guardar el último uptime recibido del ESP32.
    dispositivos[id].uptime = segundos;

    // Guardar el instante exacto de recepción.
    dispositivos[id].uptimeRecibidoEn = Date.now();

    if (id === dispositivoActual) {

        actualizarUptime(segundos);

    }

}


// Calcular el uptime estimado con los segundos transcurridos
// desde la última publicación MQTT.

function obtenerUptimeActual(datos) {

    if (datos.uptime === undefined) return 0;

    let segundos = datos.uptime;

    if (
        datos.conectado === true &&
        datos.uptimeRecibidoEn !== undefined
    ) {

        const transcurrido = Math.floor(
            (Date.now() - datos.uptimeRecibidoEn) / 1000
        );

        segundos += transcurrido;

    }

    return segundos;

}


// Actualizar el contador visual.

function actualizarUptime(segundos) {

    document.getElementById("uptime").textContent =
        convertirUptime(segundos);

}


// Esta función se ejecuta cada segundo.

function actualizarContadorUptime() {

    if (dispositivoActual === "todos") return;

    const datos = dispositivos[dispositivoActual];

    if (!datos || datos.uptime === undefined) return;

    const segundosActuales = obtenerUptimeActual(datos);

    actualizarUptime(segundosActuales);

}


// Convertir segundos a horas, minutos y segundos.

function convertirUptime(segundos) {

    segundos = Math.floor(segundos);

    const horas = Math.floor(segundos / 3600);

    const minutos = Math.floor((segundos % 3600) / 60);

    const restantes = Math.floor(segundos % 60);

    return [horas, minutos, restantes]
        .map(n => String(n).padStart(2, "0"))
        .join(":");

}


/* ==================================================
   16. ACTIVIDAD 4
   DIRECCION IP
================================================== */

function procesarIP(id, datos) {

    let ip = typeof datos === "object"
        ? datos.ip
        : datos;

    if (!ip) return;

    if (!dispositivos[id]) {

        dispositivos[id] = {};

    }

    dispositivos[id].ip = String(ip);

    if (id === dispositivoActual) {

        actualizarIP(ip);

    }

}


function actualizarIP(ip) {

    document.getElementById("direccionIP").textContent = ip;

}


/* ==================================================
   17. ACTIVIDAD 5
   CONTROL DE LEDS
================================================== */

function controlarLED(numero) {

    if (!conectado || dispositivoActual === "todos") return;

    const estado = numero === 1 ? estadoLED1 : estadoLED2;

    const nuevoEstado = !estado;

    const comando = numero === 1 ? "led1" : "led2";

    publicar(
        obtenerTopicoComando(dispositivoActual, comando),
        { estado: nuevoEstado ? "ON" : "OFF" }
    );

    registrarMensaje(
        "Comando enviado al LED " + numero + "."
    );

}


function actualizarEstadoLED(id, numero, datos) {

    let valor = typeof datos === "object"
        ? datos.estado
        : datos;

    if (valor === undefined || valor === null) return;

    const encendido =
        valor === true ||
        String(valor).toUpperCase() === "ON" ||
        String(valor) === "1" ||
        String(valor).toUpperCase() === "TRUE";

    if (!dispositivos[id]) dispositivos[id] = {};

    dispositivos[id][numero === 1 ? "led1" : "led2"] = encendido;

    if (id !== dispositivoActual) return;

    if (numero === 1) {

        estadoLED1 = encendido;

    } else {

        estadoLED2 = encendido;

    }

    actualizarInterfazLED();

}


function actualizarInterfazLED() {

    document.getElementById("estadoLED1").textContent =
        estadoLED1 ? "ENCENDIDO" : "APAGADO";

    document.getElementById("estadoLED2").textContent =
        estadoLED2 ? "ENCENDIDO" : "APAGADO";

    document.getElementById("btnLED1").textContent =
        estadoLED1 ? "Apagar" : "Encender";

    document.getElementById("btnLED2").textContent =
        estadoLED2 ? "Apagar" : "Encender";

}


/* ==================================================
   18. ACTIVIDAD 6
   BUZZER Y ALARMAS
================================================== */

function actualizarBuzzer(datos) {

    let activo = typeof datos === "object"
        ? datos.estado
        : datos;

    activo =
        activo === true ||
        String(activo).toUpperCase() === "ON" ||
        String(activo) === "1" ||
        String(activo).toUpperCase() === "TRUE";

    const elemento = document.getElementById("estadoBuzzer");

    elemento.className = "estado";

    if (activo) {

        elemento.classList.add("estado-alarma");

        elemento.textContent = "BUZZER ACTIVO";

    } else {

        elemento.classList.add("estado-normal");

        elemento.textContent = "BUZZER INACTIVO";

    }

}


/* ==================================================
   19. ACTIVIDAD 7
   CONFIRMACION DE COMANDOS
================================================== */

function procesarConfirmacion(datos) {

    let mensaje = typeof datos === "object"
        ? datos.mensaje || datos.estado || JSON.stringify(datos)
        : String(datos);

    const elemento = document.getElementById(
        "confirmacionComando"
    );

    elemento.textContent = mensaje;

    const registro = document.getElementById(
        "registroConfirmaciones"
    );

    const linea = document.createElement("p");

    linea.textContent =
        "[" + new Date().toLocaleTimeString() + "] " + mensaje;

    registro.prepend(linea);

    while (registro.children.length > MAX_REGISTROS) {

        registro.removeChild(registro.lastChild);

    }

}


/* ==================================================
   20. PUBLICACION MQTT
================================================== */

function publicar(topic, datos) {

    if (!conectado || !clienteMQTT) {

        registrarMensaje("No se pudo publicar: sin conexión.");

        return false;

    }

    const mensaje = typeof datos === "string"
        ? datos
        : JSON.stringify(datos);

    clienteMQTT.publish(
        topic,
        mensaje,
        { qos: 0 },
        (error) => {

            if (error) {

                registrarMensaje(
                    "Error al publicar: " + error.message
                );

            }

        }
    );

    return true;

}


/* ==================================================
   21. HISTORIAL DE ALARMAS
================================================== */

function registrarAlarma(dispositivo, mensaje) {

    const fecha = new Date().toLocaleString();

    historialAlarmas.unshift(
        fecha + " | " + dispositivo + " | " + mensaje
    );

    if (historialAlarmas.length > MAX_REGISTROS) {

        historialAlarmas.pop();

    }

    const elemento = document.getElementById("historialAlarmas");

    elemento.replaceChildren();

    historialAlarmas.forEach(evento => {

        const li = document.createElement("li");

        li.textContent = evento;

        elemento.appendChild(li);

    });

}


/* ==================================================
   22. REGISTRO GENERAL
================================================== */

function registrarMensaje(mensaje) {

    const elemento = document.getElementById("registroMensajes");

    if (!elemento) return;

    const linea = document.createElement("p");

    linea.textContent =
        "[" + new Date().toLocaleTimeString() + "] " + mensaje;

    elemento.prepend(linea);

    while (elemento.children.length > MAX_REGISTROS) {

        elemento.removeChild(elemento.lastChild);

    }

}


function limpiarRegistro() {

    document.getElementById("registroMensajes").replaceChildren();

    registrarMensaje("Registro limpiado.");

}


/* ==================================================
   23. INTERFAZ DE CONEXION
================================================== */

function actualizarInterfazConexion() {

    const indicador = document.getElementById(
        "indicadorConexion"
    );

    const texto = document.getElementById(
        "estadoConexion"
    );

    const boton = document.getElementById(
        "btnConexion"
    );

    indicador.className = conectado
        ? "punto conectado"
        : "punto desconectado";

    texto.textContent = conectado
        ? "Conectado"
        : "Desconectado";

    boton.textContent = conectado
        ? "Desconectar"
        : "Conectar";

    document.getElementById("brokerEstado")
        .textContent = conectado
            ? "Conectado"
            : "Sin conexión";

    document.getElementById("clienteMQTT")
        .textContent = conectado
            ? "Activo"
            : "Inactivo";

    document.getElementById("btnFrecuencia").disabled = !conectado;

    actualizarInterfazDispositivo();

}
