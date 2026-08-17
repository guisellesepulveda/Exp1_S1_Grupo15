package com.bancoxyz.batch.transacciones;

import com.bancoxyz.batch.common.RegistroErrorListener;
import com.bancoxyz.batch.common.RegistroInvalidoException;
import org.springframework.batch.core.Job;
import org.springframework.batch.core.Step;
import org.springframework.batch.core.job.builder.JobBuilder;
import org.springframework.batch.core.launch.support.RunIdIncrementer;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.batch.core.step.builder.StepBuilder;
import org.springframework.batch.core.step.tasklet.Tasklet;
import org.springframework.batch.item.database.JdbcBatchItemWriter;
import org.springframework.batch.item.database.builder.JdbcBatchItemWriterBuilder;
import org.springframework.batch.item.file.FlatFileItemReader;
import org.springframework.batch.item.file.builder.FlatFileItemReaderBuilder;
import org.springframework.batch.repeat.RepeatStatus;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.io.FileSystemResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.PlatformTransactionManager;

import javax.sql.DataSource;

@Configuration
public class TransaccionDiariaJobConfig {

    private static final String JOB_NAME = "reporteTransaccionesDiariasJob";

    @Value("${batch.input.dir}/transacciones.csv")
    private String archivoTransacciones;

    @Bean
    public Job reporteTransaccionesDiariasJob(JobRepository jobRepository,
                                               Step truncarTransaccionesStep,
                                               Step cargarTransaccionesStep,
                                               Step generarResumenDiarioStep) {
        return new JobBuilder(JOB_NAME, jobRepository)
                .incrementer(new RunIdIncrementer())
                .start(truncarTransaccionesStep)
                .next(cargarTransaccionesStep)
                .next(generarResumenDiarioStep)
                .build();
    }

    @Bean
    public Step truncarTransaccionesStep(JobRepository jobRepository,
                                          PlatformTransactionManager transactionManager,
                                          JdbcTemplate jdbcTemplate) {
        Tasklet tasklet = (contribution, chunkContext) -> {
            jdbcTemplate.update("DELETE FROM transaccion_diaria");
            jdbcTemplate.update("DELETE FROM resumen_diario");
            return RepeatStatus.FINISHED;
        };
        return new StepBuilder("truncarTransaccionesStep", jobRepository)
                .tasklet(tasklet, transactionManager)
                .build();
    }

    @Bean
    public Step cargarTransaccionesStep(JobRepository jobRepository,
                                         PlatformTransactionManager transactionManager,
                                         JdbcTemplate jdbcTemplate) {
        return new StepBuilder("cargarTransaccionesStep", jobRepository)
                .<Transaccion, Transaccion>chunk(50, transactionManager)
                .reader(transaccionItemReader())
                .processor(new TransaccionProcessor())
                .writer(transaccionItemWriter(jdbcTemplate.getDataSource()))
                .faultTolerant()
                .skip(RegistroInvalidoException.class)
                .skipLimit(2000)
                .listener(new RegistroErrorListener<Transaccion>(jdbcTemplate, JOB_NAME))
                .build();
    }

    @Bean
    public Step generarResumenDiarioStep(JobRepository jobRepository,
                                          PlatformTransactionManager transactionManager,
                                          JdbcTemplate jdbcTemplate) {
        Tasklet tasklet = (contribution, chunkContext) -> {
            jdbcTemplate.update("""
                    INSERT INTO resumen_diario (fecha, total_debitos, total_creditos, cantidad_transacciones, cantidad_anomalias)
                    SELECT fecha,
                           COALESCE(SUM(CASE WHEN tipo = 'debito' THEN monto ELSE 0 END), 0),
                           COALESCE(SUM(CASE WHEN tipo = 'credito' THEN monto ELSE 0 END), 0),
                           COUNT(*),
                           COALESCE(SUM(CASE WHEN es_anomalia THEN 1 ELSE 0 END), 0)
                    FROM transaccion_diaria
                    GROUP BY fecha
                    """);
            return RepeatStatus.FINISHED;
        };
        return new StepBuilder("generarResumenDiarioStep", jobRepository)
                .tasklet(tasklet, transactionManager)
                .build();
    }

    private FlatFileItemReader<Transaccion> transaccionItemReader() {
        return new FlatFileItemReaderBuilder<Transaccion>()
                .name("transaccionItemReader")
                .resource(new FileSystemResource(archivoTransacciones))
                .linesToSkip(1)
                .delimited()
                .names("idTexto", "fechaTexto", "montoTexto", "tipo")
                .targetType(Transaccion.class)
                .build();
    }

    private JdbcBatchItemWriter<Transaccion> transaccionItemWriter(DataSource dataSource) {
        JdbcBatchItemWriter<Transaccion> writer = new JdbcBatchItemWriterBuilder<Transaccion>()
                .dataSource(dataSource)
                .sql("""
                        INSERT INTO transaccion_diaria (id, fecha, monto, tipo, es_anomalia, motivo_anomalia, fecha_procesado)
                        VALUES (:id, :fecha, :monto, :tipo, :esAnomalia, :motivoAnomalia, :fechaProcesado)
                        """)
                .beanMapped()
                .build();
        // se construye "a mano" (no como @Bean), asi que hay que inicializarlo nosotros mismos
        try {
            writer.afterPropertiesSet();
        } catch (Exception e) {
            throw new IllegalStateException("No se pudo inicializar el writer de transaccion_diaria", e);
        }
        return writer;
    }
}
