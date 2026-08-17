package com.bancoxyz.batch.estadocuenta;

import com.bancoxyz.batch.common.FechaUtil;
import com.bancoxyz.batch.common.RegistroInvalidoException;
import org.springframework.batch.item.ItemProcessor;

import java.math.BigDecimal;
import java.text.Normalizer;
import java.time.LocalDate;
import java.time.LocalDateTime;

/**
 * Valida y normaliza cada fila de cuentas_anuales.csv.
 * cuenta_id, fecha y monto son obligatorios: si no se pueden interpretar,
 * la fila se salta. La descripcion vacia y las tildes inconsistentes en el
 * tipo de movimiento (deposito / depósito) se corrigen sin descartar la fila.
 */
public class MovimientoAnualProcessor implements ItemProcessor<MovimientoAnual, MovimientoAnual> {

    @Override
    public MovimientoAnual process(MovimientoAnual item) {
        item.setCuentaId(parseCuentaId(item.getCuentaIdTexto()));

        LocalDate fecha = FechaUtil.parseFecha(item.getFechaTexto());
        if (fecha == null) {
            throw new RegistroInvalidoException("Fecha invalida: " + item.getFechaTexto());
        }
        item.setFecha(fecha);

        String montoTexto = item.getMontoTexto();
        if (montoTexto == null || montoTexto.isBlank()) {
            throw new RegistroInvalidoException("Monto vacio para cuenta_id=" + item.getCuentaIdTexto());
        }
        BigDecimal monto;
        try {
            monto = new BigDecimal(montoTexto.trim());
        } catch (NumberFormatException e) {
            throw new RegistroInvalidoException("Monto invalido: " + montoTexto);
        }
        item.setMonto(monto);

        item.setTipoMovimiento(normalizarTexto(item.getTransaccionTexto()));

        String descripcion = item.getDescripcion();
        item.setDescripcion(descripcion == null || descripcion.isBlank() ? "Sin descripcion" : descripcion.trim());

        item.setFechaProcesado(LocalDateTime.now());

        return item;
    }

    // saca tildes y pasa a minuscula para unificar "depósito" y "deposito"
    private String normalizarTexto(String texto) {
        if (texto == null) {
            return "desconocido";
        }
        String sinTildes = Normalizer.normalize(texto.trim().toLowerCase(), Normalizer.Form.NFD)
                .replaceAll("\\p{M}", "");
        return sinTildes.isBlank() ? "desconocido" : sinTildes;
    }

    private Long parseCuentaId(String cuentaIdTexto) {
        try {
            return Long.parseLong(cuentaIdTexto.trim());
        } catch (Exception e) {
            throw new RegistroInvalidoException("cuenta_id invalido: " + cuentaIdTexto);
        }
    }
}
