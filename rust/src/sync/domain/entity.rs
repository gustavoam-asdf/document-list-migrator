#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Entity {
	Dni,
	Ruc,
}

impl Entity {
	pub const ALL: [Entity; 2] = [Entity::Dni, Entity::Ruc];

	#[must_use]
	pub fn name(self) -> &'static str {
		match self {
			Entity::Dni => "dni",
			Entity::Ruc => "ruc",
		}
	}
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum DeltaOp {
	Upsert,
	Delete,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct DeltaStream {
	pub entity: Entity,
	pub op: DeltaOp,
}

impl DeltaStream {
	pub const ALL: [DeltaStream; 4] = [
		DeltaStream::new(Entity::Dni, DeltaOp::Upsert),
		DeltaStream::new(Entity::Dni, DeltaOp::Delete),
		DeltaStream::new(Entity::Ruc, DeltaOp::Upsert),
		DeltaStream::new(Entity::Ruc, DeltaOp::Delete),
	];

	#[must_use]
	pub const fn new(entity: Entity, op: DeltaOp) -> Self {
		Self { entity, op }
	}

	#[must_use]
	pub fn name(self) -> &'static str {
		match (self.entity, self.op) {
			(Entity::Dni, DeltaOp::Upsert) => "dni:upsert",
			(Entity::Dni, DeltaOp::Delete) => "dni:delete",
			(Entity::Ruc, DeltaOp::Upsert) => "ruc:upsert",
			(Entity::Ruc, DeltaOp::Delete) => "ruc:delete",
		}
	}

	#[must_use]
	pub fn parse(name: &str) -> Option<Self> {
		Self::ALL.into_iter().find(|stream| stream.name() == name)
	}
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PerEntity<T> {
	pub dni: T,
	pub ruc: T,
}

impl<T> PerEntity<T> {
	pub fn get(&self, entity: Entity) -> &T {
		match entity {
			Entity::Dni => &self.dni,
			Entity::Ruc => &self.ruc,
		}
	}
}
