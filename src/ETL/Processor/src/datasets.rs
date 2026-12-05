//! O que cada módulo lê e publica. O motor está em `payloads.rs`.
//!
//! `tables`: sufixo do arquivo e colunas na ordem do CSV; `?coluna` pode faltar no arquivo, e aí o campo não sai.
//! `fields`: um item por campo do JSON, na ordem de saída:
//!   `nome` ou `nome=coluna`           texto da coluna ("" quando vazia)
//!   `nome='fixo'`                     texto fixo
//!   `nome=@`                          papel do CNPJ no registro (emitente, destinatario)
//!   `nome=?coluna`                    true para sim, s, true ou 1
//!   `nome=coluna>tabela.campo`        campo da primeira linha de `lookups` com aquele código
//!   `nome=[coluna>tabela.campo,...]`  lista com todas as linhas daquele código
//!   `nome={ ... }`                    objeto
//! `sort`: colunas que ordenam os registros de um CNPJ, com os mesmos `'fixo'` e `@`.
use crate::csv::{Encoding, Format};

pub struct Dataset {
    pub key: &'static str,
    pub format: Format,
    pub tables: &'static [(&'static str, &'static str)],
    pub links: Option<Links>,
    pub lookups: &'static [Lookup],
    pub events: &'static [Event],
    pub output: Output,
}

/// CNPJs de cada chave, para os registros que não trazem o CNPJ na própria linha.
pub struct Links {
    pub key: &'static str,
    /// Tabela, coluna do CNPJ e papel.
    pub owners: &'static [(usize, &'static str, &'static str)],
    pub distinct: bool,
}

pub struct Lookup {
    pub name: &'static str,
    pub rows: Rows,
}

pub enum Rows {
    Csv {
        table: usize,
        key: &'static str,
        order: &'static str,
    },
    /// Código e descrição; o campo se chama `descricao`.
    Codes(&'static [(&'static str, &'static str)]),
}

pub struct Event {
    pub table: usize,
    /// Coluna do CNPJ e papel. Vazio: os CNPJs vêm de `links`.
    pub owners: &'static [(&'static str, &'static str)],
    pub sort: &'static str,
    pub fields: &'static str,
}

pub enum Output {
    /// Diretório com vários Parquets: {"updated_at", "<coleção>": [registros]}, com parte dos registros em cada um.
    Parts(&'static str),
    /// Um Parquet com {"updated_at", "<coleção>": [registros]}.
    List(&'static str),
    /// Um Parquet com {"updated_at", campos do primeiro registro}. `unique` recusa CNPJ repetido.
    Single { unique: bool },
}

const PORTAL: Format = Format { delimiter: b';', encoding: Encoding::Cp1252, strict: true };
const CNO: Format = Format { delimiter: b',', encoding: Encoding::Latin1, strict: false };
const RNTRC: Format = Format { delimiter: b';', encoding: Encoding::Latin1, strict: false };

pub const DATASETS: &[Dataset] = &[
    Dataset {
        key: "favorecidos_pj",
        format: PORTAL,
        tables: &[
            (
                "_CNPJ.csv",
                "cnpj razao_social nome_fantasia cod_cnae cod_natureza_juridica tipo_pessoa logradouro numero \
                    complemento cep bairro municipio uf",
            ),
            ("_CNAE.csv", "cod_secao desc_secao cod_subclasse desc_subclasse"),
            (
                "_NaturezaJuridica.csv",
                "cod_natureza_juridica desc_natureza_juridica cod_tipo_natureza_juridica desc_tipo_natureza_juridica",
            ),
        ],
        links: None,
        lookups: &[
            Lookup { name: "cnaes", rows: Rows::Csv { table: 1, key: "cod_subclasse", order: "cod_secao desc_subclasse" } },
            Lookup {
                name: "naturezas",
                rows: Rows::Csv {
                    table: 2,
                    key: "cod_natureza_juridica",
                    order: "cod_tipo_natureza_juridica desc_natureza_juridica",
                },
            },
        ],
        events: &[Event {
            table: 0,
            owners: &[("cnpj", "")],
            sort: "",
            fields: "razao_social nome_fantasia tipo_pessoa cnae={ codigo=cod_cnae \
                    descricao=cod_cnae>cnaes.desc_subclasse secao_codigo=cod_cnae>cnaes.cod_secao \
                    secao_descricao=cod_cnae>cnaes.desc_secao } natureza_juridica={ codigo=cod_natureza_juridica \
                    descricao=cod_natureza_juridica>naturezas.desc_natureza_juridica \
                    tipo_codigo=cod_natureza_juridica>naturezas.cod_tipo_natureza_juridica \
                    tipo_descricao=cod_natureza_juridica>naturezas.desc_tipo_natureza_juridica } endereco={ logradouro \
                    numero complemento cep bairro municipio uf }",
        }],
        output: Output::Single { unique: true },
    },
    Dataset {
        key: "ceis",
        format: PORTAL,
        tables: &[(
            "_CEIS.csv",
            "cadastro codigo_sancao tipo_pessoa cpf_cnpj_sancionado nome_sancionado nome_informado_orgao \
                    razao_social_receita nome_fantasia_receita numero_processo categoria_sancao data_inicio_sancao \
                    data_final_sancao data_publicacao publicacao detalhamento_publicacao data_transito_julgado \
                    abrangencia_sancao orgao_sancionador uf_orgao_sancionador esfera_orgao_sancionador \
                    fundamentacao_legal data_origem_informacao origem_informacoes observacoes",
        )],
        links: None,
        lookups: &[],
        events: &[Event {
            table: 0,
            owners: &[("cpf_cnpj_sancionado", "")],
            sort: "codigo_sancao numero_processo data_inicio_sancao",
            fields: "cadastro codigo=codigo_sancao tipo_pessoa nome_sancionado nome_informado_orgao razao_social_receita \
                    nome_fantasia_receita numero_processo categoria=categoria_sancao data_inicio=data_inicio_sancao \
                    data_final=data_final_sancao data_publicacao publicacao detalhamento_publicacao \
                    data_transito_julgado abrangencia=abrangencia_sancao orgao_sancionador uf_orgao_sancionador \
                    esfera_orgao_sancionador fundamentacao_legal data_origem_informacao origem_informacoes observacoes",
        }],
        output: Output::List("sancoes"),
    },
    Dataset {
        key: "cepim",
        format: PORTAL,
        tables: &[("_CEPIM.csv", "cnpj_entidade nome_entidade numero_convenio orgao_concedente motivo_impedimento")],
        links: None,
        lookups: &[],
        events: &[Event {
            table: 0,
            owners: &[("cnpj_entidade", "")],
            sort: "numero_convenio orgao_concedente motivo_impedimento",
            fields: "nome_entidade numero_convenio orgao_concedente motivo=motivo_impedimento",
        }],
        output: Output::List("impedimentos"),
    },
    Dataset {
        key: "cnep",
        format: PORTAL,
        tables: &[(
            "_CNEP.csv",
            "cadastro codigo_sancao tipo_pessoa cpf_cnpj_sancionado nome_sancionado nome_informado_orgao \
                    razao_social_receita nome_fantasia_receita numero_processo categoria_sancao valor_multa \
                    data_inicio_sancao data_final_sancao data_publicacao publicacao detalhamento_publicacao \
                    data_transito_julgado abrangencia_sancao orgao_sancionador uf_orgao_sancionador \
                    esfera_orgao_sancionador fundamentacao_legal data_origem_informacao origem_informacoes observacoes",
        )],
        links: None,
        lookups: &[],
        events: &[Event {
            table: 0,
            owners: &[("cpf_cnpj_sancionado", "")],
            sort: "codigo_sancao numero_processo data_inicio_sancao",
            fields: "cadastro codigo=codigo_sancao tipo_pessoa nome_sancionado nome_informado_orgao razao_social_receita \
                    nome_fantasia_receita numero_processo categoria=categoria_sancao valor_multa \
                    data_inicio=data_inicio_sancao data_final=data_final_sancao data_publicacao publicacao \
                    detalhamento_publicacao data_transito_julgado abrangencia=abrangencia_sancao orgao_sancionador \
                    uf_orgao_sancionador esfera_orgao_sancionador fundamentacao_legal data_origem_informacao \
                    origem_informacoes observacoes",
        }],
        output: Output::List("sancoes"),
    },
    Dataset {
        key: "acordos_leniencia",
        format: PORTAL,
        tables: &[
            (
                "_Acordos.csv",
                "id_acordo cnpj_sancionado razao_social_receita nome_fantasia_receita data_inicio data_fim situacao \
                    data_informacao numero_processo termos_acordo orgao_sancionador",
            ),
            ("_Efeitos.csv", "id_acordo efeito complemento"),
        ],
        links: None,
        lookups: &[Lookup { name: "efeitos", rows: Rows::Csv { table: 1, key: "id_acordo", order: "efeito complemento" } }],
        events: &[Event {
            table: 0,
            owners: &[("cnpj_sancionado", "")],
            sort: "id_acordo numero_processo",
            fields: "id=id_acordo razao_social_receita nome_fantasia_receita data_inicio data_fim situacao \
                    data_informacao numero_processo termos=termos_acordo orgao_sancionador \
                    efeitos=[id_acordo>efeitos.efeito,complemento]",
        }],
        output: Output::List("acordos"),
    },
    Dataset {
        key: "licitacoes",
        format: PORTAL,
        tables: &[
            (
                "_Licitação.csv",
                "numero_licitacao codigo_ug nome_ug codigo_modalidade modalidade numero_processo objeto situacao \
                    codigo_orgao_superior nome_orgao_superior codigo_orgao nome_orgao uf municipio data_resultado \
                    data_abertura valor",
            ),
            (
                "_ItemLicitação.csv",
                "numero_licitacao codigo_ug nome_ug codigo_modalidade modalidade numero_processo codigo_orgao \
                    nome_orgao codigo_item descricao quantidade valor_item codigo_vencedor nome_vencedor",
            ),
            (
                "_ParticipantesLicitação.csv",
                "numero_licitacao codigo_ug nome_ug codigo_modalidade modalidade numero_processo codigo_orgao \
                    nome_orgao codigo_item descricao_item codigo_participante nome_participante flag_vencedor",
            ),
            (
                "_EmpenhosRelacionados.csv",
                "numero_licitacao codigo_ug nome_ug codigo_modalidade modalidade numero_processo codigo_empenho \
                    data_emissao observacao valor_empenho",
            ),
        ],
        links: Some(Links {
            key: "numero_licitacao codigo_ug codigo_modalidade numero_processo",
            owners: &[(2, "codigo_participante", ""), (1, "codigo_vencedor", "")],
            distinct: true,
        }),
        lookups: &[],
        events: &[
            Event {
                table: 0,
                owners: &[],
                sort: "'0' numero_licitacao numero_processo",
                fields: "tipo_registro='licitacao' numero=numero_licitacao numero_processo objeto situacao \
                    modalidade_codigo=codigo_modalidade modalidade ug_codigo=codigo_ug ug_nome=nome_ug \
                    orgao_codigo=codigo_orgao orgao_nome=nome_orgao orgao_superior_codigo=codigo_orgao_superior \
                    orgao_superior_nome=nome_orgao_superior uf municipio data_resultado data_abertura valor",
            },
            Event {
                table: 2,
                owners: &[("codigo_participante", "")],
                sort: "'1' numero_licitacao codigo_item codigo_participante",
                fields: "tipo_registro='participacao' numero=numero_licitacao numero_processo \
                    modalidade_codigo=codigo_modalidade modalidade ug_codigo=codigo_ug ug_nome=nome_ug \
                    orgao_codigo=codigo_orgao orgao_nome=nome_orgao item_codigo=codigo_item \
                    item_descricao=descricao_item participante_nome=nome_participante vencedor=flag_vencedor",
            },
            Event {
                table: 1,
                owners: &[("codigo_vencedor", "")],
                sort: "'2' numero_licitacao codigo_item codigo_vencedor",
                fields: "tipo_registro='item_vencido' numero=numero_licitacao numero_processo \
                    modalidade_codigo=codigo_modalidade modalidade ug_codigo=codigo_ug ug_nome=nome_ug \
                    orgao_codigo=codigo_orgao orgao_nome=nome_orgao item_codigo=codigo_item item_descricao=descricao \
                    quantidade valor_item vencedor_nome=nome_vencedor",
            },
            Event {
                table: 3,
                owners: &[],
                sort: "'3' numero_licitacao codigo_empenho",
                fields: "tipo_registro='empenho' numero=numero_licitacao numero_processo modalidade_codigo=codigo_modalidade \
                    modalidade ug_codigo=codigo_ug ug_nome=nome_ug empenho_codigo=codigo_empenho data_emissao observacao \
                    valor_empenho",
            },
        ],
        output: Output::Parts("licitacoes"),
    },
    Dataset {
        key: "contratos",
        format: PORTAL,
        tables: &[
            (
                "_Compras.csv",
                "numero_contrato objeto fundamento_legal modalidade situacao codigo_orgao_superior \
                    nome_orgao_superior codigo_orgao nome_orgao codigo_ug nome_ug data_assinatura data_publicacao \
                    data_inicio data_fim codigo_contratado nome_contratado valor_inicial valor_final numero_licitacao \
                    codigo_ug_licitacao nome_ug_licitacao codigo_modalidade_licitacao modalidade_licitacao",
            ),
            (
                "_ItemCompra.csv",
                "codigo_orgao nome_orgao codigo_ug nome_ug numero_contrato codigo_item descricao_item \
                    descricao_complementar quantidade valor_item",
            ),
            (
                "_TermoAditivo.csv",
                "numero_contrato codigo_orgao_superior nome_orgao_superior codigo_orgao nome_orgao codigo_ug nome_ug \
                    numero_termo data_publicacao objeto",
            ),
            (
                "_Apostilamento.csv",
                "numero_contrato codigo_orgao_superior nome_orgao_superior codigo_orgao nome_orgao codigo_ug nome_ug \
                    numero_apostilamento descricao valor data_inclusao situacao",
            ),
        ],
        links: Some(Links {
            key: "numero_contrato codigo_orgao codigo_ug",
            owners: &[(0, "codigo_contratado", "")],
            distinct: true,
        }),
        lookups: &[],
        events: &[
            Event {
                table: 0,
                owners: &[("codigo_contratado", "")],
                sort: "'0' numero_contrato codigo_orgao codigo_ug",
                fields: "tipo_registro='contrato' numero=numero_contrato objeto fundamento_legal modalidade situacao \
                    orgao_superior_codigo=codigo_orgao_superior orgao_superior_nome=nome_orgao_superior \
                    orgao_codigo=codigo_orgao orgao_nome=nome_orgao ug_codigo=codigo_ug ug_nome=nome_ug \
                    contratado_nome=nome_contratado data_assinatura data_publicacao data_inicio data_fim valor_inicial \
                    valor_final licitacao_numero=numero_licitacao licitacao_ug_codigo=codigo_ug_licitacao \
                    licitacao_ug_nome=nome_ug_licitacao licitacao_modalidade_codigo=codigo_modalidade_licitacao \
                    licitacao_modalidade=modalidade_licitacao",
            },
            Event {
                table: 1,
                owners: &[],
                sort: "'1' numero_contrato codigo_item",
                fields: "tipo_registro='item' numero=numero_contrato orgao_codigo=codigo_orgao orgao_nome=nome_orgao \
                    ug_codigo=codigo_ug ug_nome=nome_ug item_codigo=codigo_item item_descricao=descricao_item \
                    item_descricao_complementar=descricao_complementar quantidade valor_item",
            },
            Event {
                table: 2,
                owners: &[],
                sort: "'2' numero_contrato numero_termo",
                fields: "tipo_registro='termo_aditivo' numero=numero_contrato numero_termo data_publicacao objeto \
                    orgao_codigo=codigo_orgao orgao_nome=nome_orgao ug_codigo=codigo_ug ug_nome=nome_ug",
            },
            Event {
                table: 3,
                owners: &[],
                sort: "'3' numero_contrato numero_apostilamento",
                fields: "tipo_registro='apostilamento' numero=numero_contrato numero_apostilamento descricao valor \
                    data_inclusao situacao orgao_codigo=codigo_orgao orgao_nome=nome_orgao ug_codigo=codigo_ug \
                    ug_nome=nome_ug",
            },
        ],
        output: Output::Parts("contratos"),
    },
    Dataset {
        key: "renuncias_fiscais",
        format: PORTAL,
        tables: &[
            (
                "_RenúnciasFiscais.csv",
                "ano cnpj razao_social nome_fantasia codigo_cnae cnae municipio uf tipo_renuncia beneficio \
                    fundamento_legal descricao tributo forma_tributacao valor",
            ),
            (
                "_EmpresasHabilitadas.csv",
                "cnpj razao_social nome_fantasia codigo_cnae cnae municipio uf beneficio base_legal descricao inicio \
                    fim",
            ),
            (
                "_EmpresasImunesOuIsentas.csv",
                "ano cnpj razao_social nome_fantasia codigo_cnae cnae municipio uf tipo_entidade beneficio",
            ),
            ("_RenúnciasFiscaisPorBeneficiário.csv", "ano cnpj razao_social nome_fantasia codigo_cnae cnae municipio uf valor"),
        ],
        links: None,
        lookups: &[],
        events: &[
            Event {
                table: 0,
                owners: &[("cnpj", "")],
                sort: "'0' ano beneficio tributo",
                fields: "tipo_registro='renuncia_fiscal' ano_calendario=ano razao_social nome_fantasia \
                    cnae_codigo=codigo_cnae cnae municipio uf tipo_renuncia beneficio_fiscal=beneficio fundamento_legal \
                    descricao tributo forma_tributacao valor",
            },
            Event {
                table: 1,
                owners: &[("cnpj", "")],
                sort: "'1' beneficio inicio",
                fields: "tipo_registro='empresa_habilitada' razao_social nome_fantasia cnae_codigo=codigo_cnae cnae municipio \
                    uf beneficio_fiscal=beneficio fundamento_legal=base_legal descricao inicio_habilitacao=inicio \
                    fim_habilitacao=fim",
            },
            Event {
                table: 2,
                owners: &[("cnpj", "")],
                sort: "'2' ano beneficio",
                fields: "tipo_registro='empresa_imune_ou_isenta' ano_calendario=ano razao_social nome_fantasia \
                    cnae_codigo=codigo_cnae cnae municipio uf tipo_entidade beneficio_fiscal=beneficio",
            },
            Event {
                table: 3,
                owners: &[("cnpj", "")],
                sort: "'3' ano valor",
                fields: "tipo_registro='total_por_beneficiario' ano_calendario=ano razao_social nome_fantasia \
                    cnae_codigo=codigo_cnae cnae municipio uf valor",
            },
        ],
        output: Output::Parts("renuncias"),
    },
    Dataset {
        key: "notas_fiscais",
        format: PORTAL,
        tables: &[
            (
                "_NFe_NotaFiscal.csv",
                "chave modelo serie numero natureza_operacao data_emissao evento_recente data_evento_recente \
                    cnpj_emitente razao_social_emitente inscricao_estadual_emitente uf_emitente municipio_emitente \
                    codigo_orgao_superior_destinatario orgao_superior_destinatario codigo_orgao_destinatario \
                    orgao_destinatario cnpj_destinatario nome_destinatario uf_destinatario indicador_ie_destinatario \
                    destino_operacao consumidor_final presenca_comprador valor",
            ),
            (
                "_NFe_NotaFiscalItem.csv",
                "chave modelo serie numero natureza_operacao data_emissao cnpj_emitente razao_social_emitente \
                    inscricao_estadual_emitente uf_emitente municipio_emitente codigo_orgao_superior_destinatario \
                    orgao_superior_destinatario codigo_orgao_destinatario orgao_destinatario cnpj_destinatario \
                    nome_destinatario uf_destinatario indicador_ie_destinatario destino_operacao consumidor_final \
                    presenca_comprador numero_produto descricao_produto codigo_ncm tipo_ncm cfop quantidade unidade \
                    valor_unitario valor_total",
            ),
            (
                "_NFe_NotaFiscalEvento.csv",
                "chave modelo serie numero natureza_operacao data_emissao evento data_evento descricao_evento \
                    motivo_evento",
            ),
        ],
        links: Some(Links {
            key: "chave",
            owners: &[(0, "cnpj_emitente", "emitente"), (0, "cnpj_destinatario", "destinatario")],
            distinct: false,
        }),
        lookups: &[],
        events: &[
            Event {
                table: 0,
                owners: &[],
                sort: "'0' chave @",
                fields: "tipo_registro='nota_fiscal' papel_cnpj=@ chave_acesso=chave modelo serie numero natureza_operacao \
                    data_emissao evento_mais_recente=evento_recente data_evento_mais_recente=data_evento_recente \
                    razao_social_emitente inscricao_estadual_emitente uf_emitente municipio_emitente \
                    orgao_superior_destinatario_codigo=codigo_orgao_superior_destinatario orgao_superior_destinatario \
                    orgao_destinatario_codigo=codigo_orgao_destinatario orgao_destinatario nome_destinatario \
                    uf_destinatario destino_operacao consumidor_final presenca_comprador valor",
            },
            Event {
                table: 1,
                owners: &[("cnpj_emitente", "emitente"), ("cnpj_destinatario", "destinatario")],
                sort: "'1' chave @ numero_produto",
                fields: "tipo_registro='item' papel_cnpj=@ chave_acesso=chave numero_produto descricao=descricao_produto \
                    ncm_codigo=codigo_ncm ncm_tipo=tipo_ncm cfop quantidade unidade valor_unitario valor_total",
            },
            Event {
                table: 2,
                owners: &[],
                sort: "'2' chave @ evento data_evento",
                fields: "tipo_registro='evento' papel_cnpj=@ chave_acesso=chave evento data_evento descricao=descricao_evento \
                    motivo=motivo_evento",
            },
        ],
        output: Output::Parts("notas_fiscais"),
    },
    Dataset {
        key: "convenios",
        format: PORTAL,
        tables: &[
            (
                "_Convenios.csv",
                "numero_convenio uf codigo_municipio municipio situacao numero_original numero_processo objeto \
                    codigo_orgao_superior nome_orgao_superior codigo_orgao_concedente nome_orgao_concedente \
                    codigo_ug_concedente nome_ug_concedente codigo_convenente tipo_convenente nome_convenente \
                    tipo_ente_convenente tipo_instrumento valor valor_liberado data_publicacao data_inicio data_fim \
                    valor_contrapartida data_ultima_liberacao valor_ultima_liberacao",
            ),
            ("_Convenios_OrdensBancarias.csv", "numero_convenio numero_original data_emissao numero_ordem valor_liberado"),
        ],
        links: Some(Links { key: "numero_convenio", owners: &[(0, "codigo_convenente", "")], distinct: true }),
        lookups: &[],
        events: &[
            Event {
                table: 0,
                owners: &[("codigo_convenente", "")],
                sort: "'0' numero_convenio",
                fields: "tipo_registro='convenio' numero=numero_convenio numero_original numero_processo objeto situacao \
                    tipo_instrumento tipo_convenente tipo_ente_convenente nome_convenente \
                    municipio_codigo=codigo_municipio municipio uf orgao_superior_codigo=codigo_orgao_superior \
                    orgao_superior_nome=nome_orgao_superior orgao_concedente_codigo=codigo_orgao_concedente \
                    orgao_concedente_nome=nome_orgao_concedente ug_concedente_codigo=codigo_ug_concedente \
                    ug_concedente_nome=nome_ug_concedente valor valor_liberado valor_contrapartida data_publicacao \
                    data_inicio data_fim data_ultima_liberacao valor_ultima_liberacao",
            },
            Event {
                table: 1,
                owners: &[],
                sort: "'1' numero_convenio numero_ordem",
                fields: "tipo_registro='ordem_bancaria' numero_convenio numero_original numero_ordem_bancaria=numero_ordem \
                    data_emissao valor_liberado",
            },
        ],
        output: Output::Parts("convenios"),
    },
    Dataset {
        key: "emendas_parlamentares",
        format: PORTAL,
        tables: &[(
            "EmendasParlamentares_PorFavorecido.csv",
            "codigo_emenda codigo_autor nome_autor numero tipo ano_mes codigo_favorecido favorecido \
                    natureza_juridica tipo_favorecido uf_favorecido municipio_favorecido valor_recebido",
        )],
        links: None,
        lookups: &[],
        events: &[Event {
            table: 0,
            owners: &[("codigo_favorecido", "")],
            sort: "'1' codigo_emenda ano_mes valor_recebido",
            fields: "tipo_registro='favorecimento' codigo_emenda ano_mes numero_emenda=numero tipo_emenda=tipo \
                    autor_codigo=codigo_autor autor_nome=nome_autor favorecido natureza_juridica tipo_favorecido \
                    uf_favorecido municipio_favorecido valor_recebido",
        }],
        output: Output::Parts("emendas"),
    },
    Dataset {
        key: "emendas_documentos",
        format: PORTAL,
        tables: &[(
            "_EmendasParlamentares_PorDocumento.csv",
            "codigo_emenda ano codigo_autor nome_autor numero_emenda ?possui_apoiador_solicitante valor_empenhado \
                    valor_pago tipo_emenda data_documento codigo_documento localidade uf_aplicacao municipio_aplicacao \
                    codigo_ibge fase_despesa codigo_favorecido favorecido tipo_favorecido uf_favorecido \
                    municipio_favorecido codigo_ug ug codigo_unidade_orcamentaria unidade_orcamentaria codigo_orgao \
                    orgao codigo_orgao_superior orgao_superior codigo_grupo_despesa grupo_despesa \
                    codigo_elemento_despesa elemento_despesa codigo_modalidade_aplicacao modalidade_aplicacao \
                    codigo_plano plano codigo_funcao funcao codigo_subfuncao subfuncao codigo_programa programa \
                    codigo_acao acao linguagem_cidada codigo_subtitulo subtitulo possui_convenio",
        )],
        links: None,
        lookups: &[],
        events: &[Event {
            table: 0,
            owners: &[("codigo_favorecido", "")],
            sort: "data_documento codigo_documento fase_despesa",
            fields: "codigo_emenda ano_emenda=ano autor_codigo=codigo_autor autor_nome=nome_autor numero_emenda \
                    possui_apoiador_solicitante tipo_emenda data_documento codigo_documento fase_despesa valor_empenhado \
                    valor_pago favorecido tipo_favorecido uf_favorecido municipio_favorecido \
                    localidade_aplicacao=localidade uf_aplicacao municipio_aplicacao codigo_ibge_aplicacao=codigo_ibge \
                    ug_codigo=codigo_ug ug unidade_orcamentaria_codigo=codigo_unidade_orcamentaria unidade_orcamentaria \
                    orgao_codigo=codigo_orgao orgao orgao_superior_codigo=codigo_orgao_superior orgao_superior \
                    grupo_despesa_codigo=codigo_grupo_despesa grupo_despesa \
                    elemento_despesa_codigo=codigo_elemento_despesa elemento_despesa \
                    modalidade_aplicacao_codigo=codigo_modalidade_aplicacao modalidade_aplicacao \
                    plano_orcamentario_codigo=codigo_plano plano_orcamentario=plano funcao_codigo=codigo_funcao funcao \
                    subfuncao_codigo=codigo_subfuncao subfuncao programa_codigo=codigo_programa programa \
                    acao_codigo=codigo_acao acao linguagem_cidada subtitulo_codigo=codigo_subtitulo subtitulo \
                    possui_convenio",
        }],
        output: Output::Parts("documentos"),
    },
    Dataset {
        key: "cno",
        format: CNO,
        tables: &[
            (
                "cno.csv",
                "cno codigo_pais nome_pais data_inicio data_inicio_responsabilidade data_registro cno_vinculado cep \
                    ni_responsavel qualificacao_responsavel nome codigo_municipio nome_municipio tipo_logradouro \
                    logradouro numero_logradouro bairro estado caixa_postal complemento unidade_medida area_total \
                    situacao data_situacao nome_empresarial codigo_localizacao",
            ),
            ("cno_vinculos.csv", "cno data_inicio data_fim data_registro qualificacao_contribuinte ni_responsavel"),
        ],
        links: Some(Links { key: "cno", owners: &[(0, "ni_responsavel", ""), (1, "ni_responsavel", "")], distinct: true }),
        lookups: &[
            Lookup { name: "situacoes", rows: Rows::Codes(SITUACOES) },
            Lookup { name: "qualificacoes", rows: Rows::Codes(QUALIFICACOES) },
        ],
        events: &[Event {
            table: 0,
            owners: &[],
            sort: "",
            fields: "cno nome nome_empresarial situacao={ codigo=situacao descricao=situacao>situacoes.descricao } \
                    data_inicio data_inicio_responsabilidade data_registro data_situacao cep uf=estado codigo_municipio \
                    municipio=nome_municipio tipo_logradouro logradouro numero=numero_logradouro bairro complemento \
                    unidade_medida area_total cno_vinculado codigo_pais pais=nome_pais qualificacao_responsavel={ \
                    codigo=qualificacao_responsavel descricao=qualificacao_responsavel>qualificacoes.descricao } \
                    codigo_localizacao",
        }],
        output: Output::List("obras"),
    },
    Dataset {
        key: "rntrc",
        format: RNTRC,
        tables: &[(
            ".csv",
            "nome_transportador numero_rntrc data_primeiro_cadastro situacao_rntrc cpfcnpjtransportador \
                    categoria_transportador cep municipio uf equiparado data_situacao_rntrc",
        )],
        links: None,
        lookups: &[],
        events: &[Event {
            table: 0,
            owners: &[("cpfcnpjtransportador", "")],
            sort: "numero_rntrc nome_transportador",
            fields: "numero_rntrc nome=nome_transportador categoria=categoria_transportador situacao=situacao_rntrc \
                    data_primeiro_cadastro data_situacao=data_situacao_rntrc cep municipio uf equiparado=?equiparado",
        }],
        output: Output::Single { unique: false },
    },
];

const SITUACOES: &[(&str, &str)] =
    &[("01", "NULA"), ("02", "ATIVA"), ("03", "SUSPENSA"), ("14", "PARALISADA"), ("15", "ENCERRADA")];

const QUALIFICACOES: &[(&str, &str)] = &[
    ("0070", "Proprietário do Imóvel"),
    ("0057", "Dono da Obra"),
    ("0064", "Incorporador de Construção Civil"),
    ("0053", "Pessoa Jurídica Construtora"),
    ("0111", "Sociedade Líder de Consórcio"),
    ("0109", "Consórcio"),
    ("0110", "Construção em nome coletivo"),
];
