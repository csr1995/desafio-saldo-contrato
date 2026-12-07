variable "regiao" {
  type    = string
  default = "sa-east-1"
}

variable "projeto" {
  type    = string
  default = "saldo-contrato"
}

variable "ambiente" {
  type    = string
  default = "dev"
}

variable "email_alertas" {
  type        = string
  description = "E-mail inscrito no tópico de alertas do pipeline"
}

# Dimensionamento por job. Valores saídos de scripts/dimensionamento.py (vazão medida no
# benchmark local, margem 1,5x, alvo 10/20/20 min). Com auto scaling, number_of_workers é o TETO:
# o Glue só usa o que precisa. Timeout = ~3x o tempo-alvo; somados (30+60+60 = 150 min) cabem na
# janela de 4h com folga para uma reexecução antes das 06:00.
variable "jobs" {
  type = map(object({
    worker_type       = string
    number_of_workers = number
    timeout_min       = number
  }))
  default = {
    bronze = { worker_type = "G.2X", number_of_workers = 8, timeout_min = 30 }
    silver = { worker_type = "G.2X", number_of_workers = 17, timeout_min = 60 }
    gold   = { worker_type = "G.2X", number_of_workers = 9, timeout_min = 60 }
  }
}
