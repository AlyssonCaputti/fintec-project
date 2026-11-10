"""Hierarquia de exceções do projeto."""


class FinFlowError(Exception):
    """Base para erros esperados do pipeline."""


class ConfigurationError(FinFlowError):
    """Configuração ausente ou inválida."""
